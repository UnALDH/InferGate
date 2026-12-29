package upstream

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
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

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
	}
}

func waitWG(t *testing.T, wg *sync.WaitGroup, timeout time.Duration, desc string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for WaitGroup: %s", timeout, desc)
	}
}

func updateAtomicMax(peak *atomic.Int64, val int64) {
	for {
		cur := peak.Load()
		if val <= cur {
			return
		}
		if peak.CompareAndSwap(cur, val) {
			return
		}
	}
}

func metricFloatOrZero(t *testing.T, metricsText, linePrefix string) float64 {
	t.Helper()
	for _, line := range strings.Split(metricsText, "\n") {
		if strings.HasPrefix(line, linePrefix+" ") {
			fields := strings.Fields(line)
			if len(fields) == 2 {
				v, err := strconv.ParseFloat(fields[1], 64)
				if err != nil {
					t.Fatalf("parse metric %q: %v", line, err)
				}
				return v
			}
		}
	}
	return 0
}

// wrapChatHandler tracks in-flight POST /v1/chat/completions HTTP handlers with a WaitGroup
// so tests can deterministically wait for every handler (and all its defers) to exit.
func wrapChatHandler(next http.Handler, wg *sync.WaitGroup) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" {
			wg.Add(1)
			defer wg.Done()
		}
		next.ServeHTTP(w, r)
	})
}

func parseErrorCode(t *testing.T, body []byte) string {
	t.Helper()
	var obj struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &obj); err != nil {
		t.Fatalf("decode error JSON %q: %v", string(body), err)
	}
	return obj.Error.Code
}

func readSSEUntil(t *testing.T, br *bufio.Reader, substr string, requireBlankAfter bool, timeout time.Duration) string {
	t.Helper()
	type res struct {
		text string
		err  error
	}
	ch := make(chan res, 1)
	go func() {
		var sb strings.Builder
		matched := false
		for {
			line, err := br.ReadString('\n')
			sb.WriteString(line)
			if err != nil {
				ch <- res{text: sb.String(), err: err}
				return
			}
			if !matched && strings.Contains(line, substr) {
				matched = true
				if !requireBlankAfter {
					ch <- res{text: sb.String(), err: nil}
					return
				}
				continue
			}
			if matched && strings.TrimRight(line, "\r\n") == "" {
				ch <- res{text: sb.String(), err: nil}
				return
			}
		}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("SSE read failed before seeing %q (got %q): %v", substr, r.text, r.err)
		}
		return r.text
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for SSE substring %q", timeout, substr)
		return ""
	}
}

// TestStep1DoneBeforeEOFBoundary verifies the SSE boundary where upstream has already
// written and flushed `data: [DONE]\n\n` but has not yet closed the HTTP response body (EOF):
//  1. An explicit DELETE in that window must not append a contradictory `event: error`
//     after `data: [DONE]` or flip the terminal state away from `completed`.
//  2. A client closing TCP right after reading `data: [DONE]\n\n` must still finalize
//     as `completed` (not `canceled_streaming`) and release slot/registry cleanly.
//  3. A post-[DONE] stream idle timeout must exit cleanly without emitting `event: error`.
func TestStep1DoneBeforeEOFBoundary(t *testing.T) {
	t.Run("delete_after_done_before_eof", func(t *testing.T) {
		clientGotChunk1 := make(chan struct{})
		releaseEOF := make(chan struct{})
		backendExited := make(chan struct{})
		var backendActive atomic.Int64

		var releaseOnce sync.Once
		releaseAll := func() { releaseOnce.Do(func() { close(releaseEOF) }) }
		t.Cleanup(releaseAll)

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			backendActive.Add(1)
			defer func() {
				backendActive.Add(-1)
				close(backendExited)
			}()

			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
			flusher.Flush()

			select {
			case <-clientGotChunk1:
			case <-r.Context().Done():
				return
			}

			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()

			// Hold upstream response body open before EOF until test releases or context cancels.
			select {
			case <-releaseEOF:
			case <-r.Context().Done():
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finalizeCounts := map[string]int{}
		finalizeStates := map[string]lifecycle.State{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(2, 4, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      2000,
				TTFTTimeoutMs:       2000,
				StreamIdleTimeoutMs: 5000,
				MaxRequestTimeoutMs: 10000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finalizeCounts[rc.ID]++
				finalizeStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		const reqID = "req_done_before_eof_delete"
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer client.CloseIdleConnections()

		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 SSE response, got %d", resp.StatusCode)
		}

		br := bufio.NewReader(resp.Body)
		part1 := readSSEUntil(t, br, `"chunk1"`, true, 2*time.Second)
		close(clientGotChunk1)
		part2 := readSSEUntil(t, br, "data: [DONE]", true, 2*time.Second)

		// Backend is still holding TCP open before EOF. Send explicit DELETE now.
		delReq, err := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
		if err != nil {
			t.Fatal(err)
		}
		delResp, err := client.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE failed: %v", err)
		}
		var delBody map[string]any
		_ = json.NewDecoder(delResp.Body).Decode(&delBody)
		_ = delResp.Body.Close()

		// Release backend EOF so the SSE body finishes cleanly.
		releaseAll()

		restBytes, err := io.ReadAll(br)
		if err != nil {
			t.Fatalf("read remaining SSE body failed: %v", err)
		}
		fullSSE := part1 + part2 + string(restBytes)

		select {
		case <-backendExited:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for backend handler to exit")
		}
		waitForCondition(t, 2*time.Second, "gateway handler drain after [DONE]+DELETE", func() bool {
			st := gw.Scheduler().Stats()
			return st.InFlight == 0 && st.Queued == 0 && gw.ActiveCount() == 0 && backendActive.Load() == 0
		})

		if strings.Contains(fullSSE, "event: error") || strings.Contains(fullSSE, "request_cancelled") {
			t.Fatalf("contradictory SSE error frame emitted after data: [DONE]:\n%q", fullSSE)
		}
		if !strings.Contains(fullSSE, "data: [DONE]") {
			t.Fatalf("expected data: [DONE] in SSE body, got %q", fullSSE)
		}
		if delResp.StatusCode != http.StatusNotFound {
			t.Fatalf("expected DELETE after [DONE] to return 404 (already completed), got %d body=%+v", delResp.StatusCode, delBody)
		}

		finMu.Lock()
		cnt := finalizeCounts[reqID]
		state := finalizeStates[reqID]
		finMu.Unlock()
		if cnt != 1 {
			t.Fatalf("expected finalize count=1 for %s, got %d", reqID, cnt)
		}
		if state != lifecycle.StateCompleted {
			t.Fatalf("expected terminal state completed after [DONE], got %s", state)
		}
	})

	t.Run("client_disconnect_after_done_before_eof", func(t *testing.T) {
		clientGotChunk1 := make(chan struct{})
		releaseBackend := make(chan struct{})
		backendExited := make(chan struct{})
		var backendActive atomic.Int64

		var releaseOnce sync.Once
		releaseAll := func() { releaseOnce.Do(func() { close(releaseBackend) }) }
		t.Cleanup(releaseAll)

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			backendActive.Add(1)
			defer func() {
				backendActive.Add(-1)
				close(backendExited)
			}()

			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
			flusher.Flush()

			select {
			case <-clientGotChunk1:
			case <-r.Context().Done():
				return
			}

			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()

			// Hold TCP open before EOF; exits when gateway cancels upstream or cleanup runs.
			select {
			case <-releaseBackend:
			case <-r.Context().Done():
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finalizeCounts := map[string]int{}
		finalizeStates := map[string]lifecycle.State{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(2, 4, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      2000,
				TTFTTimeoutMs:       2000,
				StreamIdleTimeoutMs: 5000,
				MaxRequestTimeoutMs: 10000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finalizeCounts[rc.ID]++
				finalizeStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		const reqID = "req_done_before_eof_disconnect"
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer client.CloseIdleConnections()

		reqCtx, cancelReq := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("expected 200 SSE response, got %d", resp.StatusCode)
		}

		br := bufio.NewReader(resp.Body)
		_ = readSSEUntil(t, br, `"chunk1"`, true, 2*time.Second)
		close(clientGotChunk1)
		_ = readSSEUntil(t, br, "data: [DONE]", true, 2*time.Second)

		// Client normally closes TCP right after receiving data: [DONE]\n\n while backend has not yet sent EOF.
		_ = resp.Body.Close()
		cancelReq()

		select {
		case <-backendExited:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for backend handler to exit after client closed post-[DONE]")
		}
		waitForCondition(t, 2*time.Second, "gateway slot/registry drain after post-[DONE] disconnect", func() bool {
			st := gw.Scheduler().Stats()
			return st.InFlight == 0 && st.Queued == 0 && gw.ActiveCount() == 0 && backendActive.Load() == 0
		})

		finMu.Lock()
		cnt := finalizeCounts[reqID]
		state := finalizeStates[reqID]
		finMu.Unlock()
		if cnt != 1 {
			t.Fatalf("expected finalize count=1 for %s, got %d", reqID, cnt)
		}
		if state != lifecycle.StateCompleted {
			t.Fatalf("expected terminal state completed on client disconnect after [DONE], got %s", state)
		}
		metricsText := scrapeMetrics(t, gwSrv.URL)
		if got := metricFloat(t, metricsText, `infergate_inflight_requests{stage="running"}`); got != 0 {
			t.Fatalf("expected running gauge=0, got %v", got)
		}
		if got := metricFloat(t, metricsText, `infergate_inflight_requests{stage="queued"}`); got != 0 {
			t.Fatalf("expected queued gauge=0, got %v", got)
		}
		if got := metricFloat(t, metricsText, `infergate_requests_total{terminal_state="completed"}`); got != 1 {
			t.Fatalf("expected completed counter=1, got %v", got)
		}
	})

	t.Run("idle_timeout_after_done_before_eof", func(t *testing.T) {
		releaseBackend := make(chan struct{})
		backendExited := make(chan struct{})
		var backendActive atomic.Int64

		var releaseOnce sync.Once
		releaseAll := func() { releaseOnce.Do(func() { close(releaseBackend) }) }
		t.Cleanup(releaseAll)

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			backendActive.Add(1)
			defer func() {
				backendActive.Add(-1)
				close(backendExited)
			}()

			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()

			// Never send EOF on our own; stall past StreamIdleTimeout until canceled.
			select {
			case <-releaseBackend:
			case <-r.Context().Done():
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finalizeCounts := map[string]int{}
		finalizeStates := map[string]lifecycle.State{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(2, 4, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      2000,
				TTFTTimeoutMs:       2000,
				StreamIdleTimeoutMs: 80,
				MaxRequestTimeoutMs: 5000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finalizeCounts[rc.ID]++
				finalizeStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		const reqID = "req_done_before_eof_idle"
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST failed: %v", err)
		}
		bodyBytes, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll failed: %v", err)
		}

		select {
		case <-backendExited:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for backend handler to exit after post-[DONE] idle window")
		}
		waitForCondition(t, 2*time.Second, "gateway drain after post-[DONE] idle window", func() bool {
			st := gw.Scheduler().Stats()
			return st.InFlight == 0 && st.Queued == 0 && gw.ActiveCount() == 0 && backendActive.Load() == 0
		})

		body := string(bodyBytes)
		if strings.Contains(body, "event: error") || strings.Contains(body, "stream_idle_timeout") {
			t.Fatalf("contradictory stream_idle_timeout error emitted after data: [DONE]:\n%q", body)
		}
		if !strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected data: [DONE] in SSE body, got %q", body)
		}
		finMu.Lock()
		cnt := finalizeCounts[reqID]
		state := finalizeStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCompleted {
			t.Fatalf("expected finalize count=1 state=completed, got count=%d state=%s", cnt, state)
		}
	})
}

// TestStep1HTTPSaturation429CancelAndReuse deterministically verifies HTTP-layer
// concurrency/queue bounds (C=2, Q=3) across both FIFO and virtual_deadline policies:
// saturation to 2 running + 3 queued, 429 queue_full with Retry-After, explicit DELETE
// of a queued request + replacement admission + second 429 overflow, full post-drain
// zero occupancy, and clean reuse with fresh requests.
func TestStep1HTTPSaturation429CancelAndReuse(t *testing.T) {
	policies := []struct {
		name      string
		makeQueue func() scheduler.WaitQueue
	}{
		{name: "fifo", makeQueue: func() scheduler.WaitQueue { return scheduler.NewFIFOQueue() }},
		{name: "virtual_deadline", makeQueue: func() scheduler.WaitQueue { return scheduler.NewVirtualDeadlineQueue() }},
	}

	for _, tc := range policies {
		t.Run(tc.name, func(t *testing.T) {
			var curActive atomic.Int64
			var peakActive atomic.Int64
			var backendWG sync.WaitGroup

			entered := make(chan string, 16)
			releaseBackend := make(chan struct{})
			var releaseOnce sync.Once
			releaseAll := func() { releaseOnce.Do(func() { close(releaseBackend) }) }
			t.Cleanup(releaseAll)

			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				backendWG.Add(1)
				defer backendWG.Done()

				cur := curActive.Add(1)
				updateAtomicMax(&peakActive, cur)
				defer curActive.Add(-1)

				id := r.Header.Get("X-Request-ID")
				select {
				case entered <- id:
				default:
				}

				flusher := w.(http.Flusher)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", id)
				flusher.Flush()

				select {
				case <-releaseBackend:
				case <-r.Context().Done():
					return
				}

				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			}))
			defer upSrv.Close()

			var finMu sync.Mutex
			finalizeCounts := map[string]int{}
			finalizeStates := map[string]lifecycle.State{}

			gw := NewHTTPDriver(upSrv.URL, "/health", true,
				WithPolicy(tc.name),
				WithScheduler(scheduler.New(2, 3, tc.makeQueue())),
				WithTimeouts(config.TimeoutsConfig{
					QueueTimeoutMs:      5000,
					TTFTTimeoutMs:       5000,
					StreamIdleTimeoutMs: 5000,
					MaxRequestTimeoutMs: 10000,
				}),
				WithOnFinalize(func(rc *lifecycle.RequestContext) {
					finMu.Lock()
					finalizeCounts[rc.ID]++
					finalizeStates[rc.ID] = rc.TerminalState()
					finMu.Unlock()
				}),
			)
			defer gw.CloseIdleConnections()
			mustProbeHealthy(t, gw)

			var handlerWG sync.WaitGroup
			gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
			defer gwSrv.Close()

			client := &http.Client{
				Transport: &http.Transport{
					MaxIdleConns:        32,
					MaxIdleConnsPerHost: 32,
				},
			}
			defer client.CloseIdleConnections()

			type httpRes struct {
				id     string
				status int
				retry  string
				body   []byte
				err    error
			}
			sendChat := func(id string) httpRes {
				req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
					strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"sat"}]}`))
				if err != nil {
					return httpRes{id: id, err: err}
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Request-ID", id)
				resp, err := client.Do(req)
				if err != nil {
					return httpRes{id: id, err: err}
				}
				b, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				return httpRes{
					id:     id,
					status: resp.StatusCode,
					retry:  resp.Header.Get("Retry-After"),
					body:   b,
					err:    rerr,
				}
			}

			var reqWG sync.WaitGroup
			results := make(chan httpRes, 16)
			startAsync := func(id string) {
				reqWG.Add(1)
				go func() {
					defer reqWG.Done()
					results <- sendChat(id)
				}()
			}

			// 1. Deterministically occupy C=2 running slots.
			startAsync("sat_run_1")
			startAsync("sat_run_2")
			for i := 0; i < 2; i++ {
				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for running holder #%d to enter backend", i+1)
				}
			}
			waitForCondition(t, 2*time.Second, "2 running slots occupied", func() bool {
				st := gw.Scheduler().Stats()
				return st.InFlight == 2 && curActive.Load() == 2 && gw.ActiveCount() == 2
			})

			// 2. Deterministically fill Q=3 queued slots.
			for i, qid := range []string{"sat_q_1", "sat_q_2", "sat_q_3"} {
				startAsync(qid)
				wantQ := i + 1
				waitForCondition(t, 2*time.Second, fmt.Sprintf("queue reaches %d after %s", wantQ, qid), func() bool {
					return gw.Scheduler().Stats().Queued == wantQ
				})
			}

			// Verify full saturated occupancy across Scheduler, Registry, and Prometheus gauges.
			waitForCondition(t, 2*time.Second, "full saturated occupancy (2 running, 3 queued, 5 active)", func() bool {
				st := gw.Scheduler().Stats()
				if st.InFlight != 2 || st.Queued != 3 || gw.ActiveCount() != 5 {
					return false
				}
				mt := scrapeMetrics(t, gwSrv.URL)
				return metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) == 2 &&
					metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) == 3
			})

			// 3. Overflow request while saturated -> HTTP 429 queue_full + Retry-After + rejected_queue_full.
			ov1 := sendChat("sat_overflow_1")
			if ov1.err != nil {
				t.Fatalf("overflow_1 error: %v", ov1.err)
			}
			if ov1.status != http.StatusTooManyRequests {
				t.Fatalf("overflow_1 expected 429, got %d body=%s", ov1.status, string(ov1.body))
			}
			if code := parseErrorCode(t, ov1.body); code != "queue_full" {
				t.Fatalf("overflow_1 expected error.code=queue_full, got %q body=%s", code, string(ov1.body))
			}
			if strings.TrimSpace(ov1.retry) == "" {
				t.Fatalf("overflow_1 expected non-empty Retry-After header")
			}
			finMu.Lock()
			ov1State := finalizeStates["sat_overflow_1"]
			ov1Cnt := finalizeCounts["sat_overflow_1"]
			finMu.Unlock()
			if ov1Cnt != 1 || ov1State != lifecycle.StateRejectedQueueFull {
				t.Fatalf("overflow_1 expected count=1 state=rejected_queue_full, got count=%d state=%s", ov1Cnt, ov1State)
			}

			// 4. Cancel 1 queued request (sat_q_2) via DELETE -> 200 previous_state=queued, caller receives 499.
			delReq, err := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/sat_q_2", nil)
			if err != nil {
				t.Fatal(err)
			}
			delResp, err := client.Do(delReq)
			if err != nil {
				t.Fatalf("DELETE sat_q_2 failed: %v", err)
			}
			var delBody map[string]any
			if err := json.NewDecoder(delResp.Body).Decode(&delBody); err != nil {
				t.Fatalf("decode DELETE response: %v", err)
			}
			_ = delResp.Body.Close()
			if delResp.StatusCode != http.StatusOK || delBody["cancelled"] != true || delBody["previous_state"] != "queued" {
				t.Fatalf("expected DELETE 200 cancelled=true previous_state=queued, got status=%d body=%+v", delResp.StatusCode, delBody)
			}

			select {
			case q2Res := <-results:
				if q2Res.err != nil {
					t.Fatalf("sat_q_2 caller err: %v", q2Res.err)
				}
				if q2Res.id != "sat_q_2" {
					t.Fatalf("expected sat_q_2 to return first on cancel, got %s (status=%d)", q2Res.id, q2Res.status)
				}
				if q2Res.status != statusClientClosedRequest {
					t.Fatalf("sat_q_2 expected HTTP 499, got %d body=%s", q2Res.status, string(q2Res.body))
				}
				if code := parseErrorCode(t, q2Res.body); code != "request_cancelled" {
					t.Fatalf("sat_q_2 expected error.code=request_cancelled, got %q", code)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for cancelled queued request sat_q_2 caller response")
			}

			waitForCondition(t, 2*time.Second, "queue shrinks to 2 after canceling sat_q_2", func() bool {
				st := gw.Scheduler().Stats()
				return st.InFlight == 2 && st.Queued == 2 && gw.ActiveCount() == 4
			})

			// 5. Enqueue replacement request sat_q_4 -> Queued returns to 3, and overflow_2 gets 429 queue_full.
			startAsync("sat_q_4")
			waitForCondition(t, 2*time.Second, "replacement sat_q_4 refills queue to 3", func() bool {
				st := gw.Scheduler().Stats()
				return st.InFlight == 2 && st.Queued == 3 && gw.ActiveCount() == 5
			})

			ov2 := sendChat("sat_overflow_2")
			if ov2.err != nil {
				t.Fatalf("overflow_2 error: %v", ov2.err)
			}
			if ov2.status != http.StatusTooManyRequests {
				t.Fatalf("overflow_2 expected 429, got %d body=%s", ov2.status, string(ov2.body))
			}
			if code := parseErrorCode(t, ov2.body); code != "queue_full" {
				t.Fatalf("overflow_2 expected error.code=queue_full, got %q", code)
			}
			if strings.TrimSpace(ov2.retry) == "" {
				t.Fatalf("overflow_2 expected non-empty Retry-After header")
			}
			finMu.Lock()
			ov2State := finalizeStates["sat_overflow_2"]
			ov2Cnt := finalizeCounts["sat_overflow_2"]
			q2State := finalizeStates["sat_q_2"]
			q2Cnt := finalizeCounts["sat_q_2"]
			finMu.Unlock()
			if ov2Cnt != 1 || ov2State != lifecycle.StateRejectedQueueFull {
				t.Fatalf("overflow_2 expected count=1 state=rejected_queue_full, got count=%d state=%s", ov2Cnt, ov2State)
			}
			if q2Cnt != 1 || q2State != lifecycle.StateCanceledInQueue {
				t.Fatalf("sat_q_2 expected count=1 state=canceled_in_queue, got count=%d state=%s", q2Cnt, q2State)
			}

			// 6. Release backend and wait for all active HTTP handlers + backend handlers to exit.
			releaseAll()
			waitWG(t, &reqWG, 5*time.Second, "saturation request clients")
			waitWG(t, &handlerWG, 5*time.Second, "gateway chat handlers")
			waitWG(t, &backendWG, 5*time.Second, "backend handlers")

			close(results)
			completedIDs := map[string]bool{}
			for r := range results {
				if r.err != nil {
					t.Fatalf("request %s failed: %v", r.id, r.err)
				}
				if r.status != http.StatusOK {
					t.Fatalf("request %s expected 200, got %d body=%s", r.id, r.status, string(r.body))
				}
				completedIDs[r.id] = true
			}
			for _, wantID := range []string{"sat_run_1", "sat_run_2", "sat_q_1", "sat_q_3", "sat_q_4"} {
				if !completedIDs[wantID] {
					t.Fatalf("expected %s to complete with 200, completed=%+v", wantID, completedIDs)
				}
			}

			if peak := peakActive.Load(); peak != 2 {
				t.Fatalf("expected backend peakActive == 2 (and <= 2), got %d", peak)
			}
			if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 {
				t.Fatalf("expected post-drain Scheduler Stats == {0,0}, got %+v", st)
			}
			if ac := gw.Registry().ActiveCount(); ac != 0 {
				t.Fatalf("expected post-drain Registry.ActiveCount == 0, got %d", ac)
			}
			if ca := curActive.Load(); ca != 0 {
				t.Fatalf("expected post-drain backend curActive == 0, got %d", ca)
			}
			mt := scrapeMetrics(t, gwSrv.URL)
			if got := metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`); got != 0 {
				t.Fatalf("expected post-drain Prometheus running gauge == 0, got %v", got)
			}
			if got := metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`); got != 0 {
				t.Fatalf("expected post-drain Prometheus queued gauge == 0, got %v", got)
			}

			// 7. Reuse check: 2 fresh requests succeed cleanly and return all occupancies to 0.
			var reuseWG sync.WaitGroup
			reuseRes := make(chan httpRes, 2)
			for _, rid := range []string{"sat_reuse_1", "sat_reuse_2"} {
				reuseWG.Add(1)
				go func(id string) {
					defer reuseWG.Done()
					reuseRes <- sendChat(id)
				}(rid)
			}
			waitWG(t, &reuseWG, 5*time.Second, "reuse requests")
			waitWG(t, &handlerWG, 5*time.Second, "reuse gateway handlers")
			waitWG(t, &backendWG, 5*time.Second, "reuse backend handlers")
			close(reuseRes)
			for r := range reuseRes {
				if r.err != nil || r.status != http.StatusOK {
					t.Fatalf("reuse request %s failed: status=%d err=%v body=%s", r.id, r.status, r.err, string(r.body))
				}
			}
			if peak := peakActive.Load(); peak != 2 {
				t.Fatalf("expected peakActive <= 2 after reuse, got %d", peak)
			}
			if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 {
				t.Fatalf("expected post-reuse Scheduler Stats == {0,0}, got %+v", st)
			}
			if ac := gw.Registry().ActiveCount(); ac != 0 {
				t.Fatalf("expected post-reuse Registry.ActiveCount == 0, got %d", ac)
			}
			if ca := curActive.Load(); ca != 0 {
				t.Fatalf("expected post-reuse backend curActive == 0, got %d", ca)
			}
		})
	}
}

type raceStreamGate struct {
	chunk1Ack    chan struct{}
	readyForRace chan struct{}
	allowFinish  chan struct{}
	sawCancel    chan struct{}
	exited       chan struct{}
	finishOnce   sync.Once
}

func newRaceStreamGate() *raceStreamGate {
	return &raceStreamGate{
		chunk1Ack:    make(chan struct{}),
		readyForRace: make(chan struct{}),
		allowFinish:  make(chan struct{}),
		sawCancel:    make(chan struct{}),
		exited:       make(chan struct{}),
	}
}

func (g *raceStreamGate) releaseFinish() {
	g.finishOnce.Do(func() { close(g.allowFinish) })
}

// TestStep1CancelVsCompletionRace tests streaming cancel vs. completion races across both
// explicit DELETE and client TCP disconnect groups:
//   - cancel_first: confirm gateway observed cancel before allowing backend to finish
//   - complete_first: wait for [DONE] + EOF + handler unregister, then send late DELETE (404)
//   - simultaneous_race: 24 unique pre-generated IDs racing cancel vs [DONE]+EOF concurrently
func TestStep1CancelVsCompletionRace(t *testing.T) {
	newControlledRaceEnv := func(t *testing.T, maxConc, maxQueue int) (
		gw *HTTPDriver,
		gwSrv *httptest.Server,
		handlerWG *sync.WaitGroup,
		backendWG *sync.WaitGroup,
		backendActive *atomic.Int64,
		registerGate func(id string) *raceStreamGate,
		finalizeInfo func() (map[string]int, map[string]lifecycle.State),
		waitFinalized func(id string) <-chan struct{},
	) {
		t.Helper()
		var gateMu sync.Mutex
		gates := map[string]*raceStreamGate{}
		registerGate = func(id string) *raceStreamGate {
			g := newRaceStreamGate()
			gateMu.Lock()
			gates[id] = g
			gateMu.Unlock()
			t.Cleanup(g.releaseFinish)
			return g
		}

		backendWG = &sync.WaitGroup{}
		backendActive = &atomic.Int64{}
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			id := r.Header.Get("X-Request-ID")
			gateMu.Lock()
			g := gates[id]
			gateMu.Unlock()
			if g == nil {
				http.Error(w, "unknown gate id", http.StatusInternalServerError)
				return
			}

			backendWG.Add(1)
			backendActive.Add(1)
			defer func() {
				backendActive.Add(-1)
				close(g.exited)
				backendWG.Done()
			}()

			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
			flusher.Flush()

			select {
			case <-g.chunk1Ack:
			case <-r.Context().Done():
				close(g.sawCancel)
				return
			}

			close(g.readyForRace)

			select {
			case <-g.allowFinish:
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			case <-r.Context().Done():
				close(g.sawCancel)
			}
		}))
		t.Cleanup(upSrv.Close)

		var finMu sync.Mutex
		counts := map[string]int{}
		states := map[string]lifecycle.State{}
		finChs := map[string]chan struct{}{}
		getFinChLocked := func(id string) chan struct{} {
			ch, ok := finChs[id]
			if !ok {
				ch = make(chan struct{})
				finChs[id] = ch
			}
			return ch
		}
		waitFinalized = func(id string) <-chan struct{} {
			finMu.Lock()
			defer finMu.Unlock()
			return getFinChLocked(id)
		}
		finalizeInfo = func() (map[string]int, map[string]lifecycle.State) {
			finMu.Lock()
			defer finMu.Unlock()
			c := make(map[string]int, len(counts))
			s := make(map[string]lifecycle.State, len(states))
			for k, v := range counts {
				c[k] = v
			}
			for k, v := range states {
				s[k] = v
			}
			return c, s
		}

		gw = NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(maxConc, maxQueue, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      5000,
				TTFTTimeoutMs:       5000,
				StreamIdleTimeoutMs: 5000,
				MaxRequestTimeoutMs: 15000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				counts[rc.ID]++
				states[rc.ID] = rc.TerminalState()
				ch := getFinChLocked(rc.ID)
				if counts[rc.ID] == 1 {
					close(ch)
				}
				finMu.Unlock()
			}),
		)
		t.Cleanup(gw.CloseIdleConnections)
		mustProbeHealthy(t, gw)

		handlerWG = &sync.WaitGroup{}
		gwSrv = httptest.NewServer(wrapChatHandler(gw.Handler(), handlerWG))
		t.Cleanup(gwSrv.Close)
		return
	}

	assertDrained := func(t *testing.T, gw *HTTPDriver, gwSrv *httptest.Server, handlerWG, backendWG *sync.WaitGroup, backendActive *atomic.Int64) {
		t.Helper()
		waitWG(t, handlerWG, 3*time.Second, "gateway handlers")
		waitWG(t, backendWG, 3*time.Second, "backend handlers")
		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 {
			t.Fatalf("expected drained scheduler {0,0}, got %+v", st)
		}
		if ac := gw.Registry().ActiveCount(); ac != 0 {
			t.Fatalf("expected drained Registry.ActiveCount == 0, got %d", ac)
		}
		if ba := backendActive.Load(); ba != 0 {
			t.Fatalf("expected drained backendActive == 0, got %d", ba)
		}
		mt := scrapeMetrics(t, gwSrv.URL)
		if got := metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`); got != 0 {
			t.Fatalf("expected Prometheus running gauge == 0, got %v", got)
		}
		if got := metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`); got != 0 {
			t.Fatalf("expected Prometheus queued gauge == 0, got %v", got)
		}
	}

	modes := []string{"explicit_delete", "client_disconnect"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Run("cancel_first", func(t *testing.T) {
				gw, gwSrv, handlerWG, backendWG, backendActive, registerGate, finalizeInfo, waitFinalized := newControlledRaceEnv(t, 2, 4)

				const reqID = "race_cancel_first"
				g := registerGate(reqID)
				finCh := waitFinalized(reqID)

				client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
				defer client.CloseIdleConnections()

				reqCtx, cancelClient := context.WithCancel(context.Background())
				defer cancelClient()
				req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
					strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Request-ID", reqID)

				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("POST failed: %v", err)
				}
				if resp.StatusCode != http.StatusOK {
					_ = resp.Body.Close()
					t.Fatalf("expected 200 SSE, got %d", resp.StatusCode)
				}

				br := bufio.NewReader(resp.Body)
				part1 := readSSEUntil(t, br, `"chunk1"`, true, 2*time.Second)
				close(g.chunk1Ack)
				select {
				case <-g.readyForRace:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for backend to park before finish")
				}

				// Trigger cancel BEFORE releasing allowFinish.
				if mode == "explicit_delete" {
					delReq, err := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
					if err != nil {
						t.Fatal(err)
					}
					delResp, err := client.Do(delReq)
					if err != nil {
						t.Fatalf("DELETE failed: %v", err)
					}
					var delBody map[string]any
					_ = json.NewDecoder(delResp.Body).Decode(&delBody)
					_ = delResp.Body.Close()
					if delResp.StatusCode != http.StatusOK || delBody["cancelled"] != true || delBody["previous_state"] != "running" {
						t.Fatalf("expected DELETE 200 previous_state=running, got %d body=%+v", delResp.StatusCode, delBody)
					}
				} else {
					_ = resp.Body.Close()
					cancelClient()
				}

				// Confirm gateway observed cancel and propagated it to backend BEFORE allowing backend finish.
				select {
				case <-g.sawCancel:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for backend to observe gateway cancel propagation")
				}
				select {
				case <-finCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for finalize callback")
				}
				g.releaseFinish()

				if mode == "explicit_delete" {
					rest, err := io.ReadAll(br)
					_ = resp.Body.Close()
					if err != nil {
						t.Fatalf("reading SSE after explicit DELETE failed: %v", err)
					}
					full := part1 + string(rest)
					if !strings.Contains(full, "event: error") || !strings.Contains(full, "request_cancelled") {
						t.Fatalf("expected SSE event: error (request_cancelled), got %q", full)
					}
					if strings.Contains(full, "data: [DONE]") || strings.Contains(full, "[DONE]") {
						t.Fatalf("must NOT emit trailing [DONE] on cancel_first, got %q", full)
					}
				}

				assertDrained(t, gw, gwSrv, handlerWG, backendWG, backendActive)

				counts, states := finalizeInfo()
				if counts[reqID] != 1 || states[reqID] != lifecycle.StateCanceledStreaming {
					t.Fatalf("expected count=1 state=canceled_streaming, got count=%d state=%s", counts[reqID], states[reqID])
				}
			})

			t.Run("complete_first", func(t *testing.T) {
				gw, gwSrv, handlerWG, backendWG, backendActive, registerGate, finalizeInfo, waitFinalized := newControlledRaceEnv(t, 2, 4)

				const reqID = "race_complete_first"
				g := registerGate(reqID)
				finCh := waitFinalized(reqID)

				client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
				defer client.CloseIdleConnections()

				reqCtx, cancelClient := context.WithCancel(context.Background())
				defer cancelClient()
				req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
					strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Request-ID", reqID)

				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("POST failed: %v", err)
				}
				if resp.StatusCode != http.StatusOK {
					_ = resp.Body.Close()
					t.Fatalf("expected 200 SSE, got %d", resp.StatusCode)
				}

				br := bufio.NewReader(resp.Body)
				part1 := readSSEUntil(t, br, `"chunk1"`, true, 2*time.Second)
				close(g.chunk1Ack)
				select {
				case <-g.readyForRace:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for backend readyForRace")
				}

				// Allow backend to finish FIRST with [DONE] + EOF.
				g.releaseFinish()
				rest, err := io.ReadAll(br)
				_ = resp.Body.Close()
				if err != nil {
					t.Fatalf("read SSE to EOF failed: %v", err)
				}
				full := part1 + string(rest)
				if !strings.Contains(full, "data: [DONE]") {
					t.Fatalf("expected data: [DONE] in completed stream, got %q", full)
				}
				if strings.Contains(full, "event: error") {
					t.Fatalf("unexpected event: error in completed stream: %q", full)
				}

				// Wait until finalize callback fired AND handler unregistered (ActiveCount == 0).
				select {
				case <-finCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for finalize callback")
				}
				assertDrained(t, gw, gwSrv, handlerWG, backendWG, backendActive)

				// Late cancel after completion + unregister:
				if mode == "client_disconnect" {
					cancelClient()
				}
				delReq, err := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
				if err != nil {
					t.Fatal(err)
				}
				delResp, err := client.Do(delReq)
				if err != nil {
					t.Fatalf("late DELETE failed: %v", err)
				}
				_ = delResp.Body.Close()
				if delResp.StatusCode != http.StatusNotFound {
					t.Fatalf("expected late DELETE after completion to return 404, got %d", delResp.StatusCode)
				}

				counts, states := finalizeInfo()
				if counts[reqID] != 1 || states[reqID] != lifecycle.StateCompleted {
					t.Fatalf("expected count=1 state=completed, got count=%d state=%s", counts[reqID], states[reqID])
				}
			})

			t.Run("simultaneous_race", func(t *testing.T) {
				const total = 24
				const waveSize = 6
				gw, gwSrv, handlerWG, backendWG, backendActive, registerGate, finalizeInfo, _ := newControlledRaceEnv(t, waveSize+2, total)

				expectedIDs := make([]string, total)
				for i := 0; i < total; i++ {
					expectedIDs[i] = fmt.Sprintf("race_%s_%02d", mode, i)
				}

				var errMu sync.Mutex
				var errs []string
				recordErr := func(format string, args ...any) {
					errMu.Lock()
					errs = append(errs, fmt.Sprintf(format, args...))
					errMu.Unlock()
				}

				var bodyMu sync.Mutex
				streamBodies := map[string]string{}

				client := &http.Client{
					Transport: &http.Transport{
						DisableKeepAlives: true,
					},
				}
				defer client.CloseIdleConnections()

				// Run in waves of 6 so all 24 races run tightly with high concurrency and low FD pressure.
				for base := 0; base < total; base += waveSize {
					var waveWG sync.WaitGroup
					for j := 0; j < waveSize && base+j < total; j++ {
						idx := base + j
						id := expectedIDs[idx]
						g := registerGate(id)
						waveWG.Add(1)
						go func(i int, reqID string, gate *raceStreamGate) {
							defer waveWG.Done()
							reqCtx, cancelClient := context.WithCancel(context.Background())
							defer cancelClient()

							req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
								strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"race"}]}`))
							if err != nil {
								recordErr("%s new req: %v", reqID, err)
								return
							}
							req.Header.Set("Content-Type", "application/json")
							req.Header.Set("X-Request-ID", reqID)

							resp, err := client.Do(req)
							if err != nil {
								recordErr("%s POST failed: %v", reqID, err)
								return
							}
							if resp.StatusCode != http.StatusOK {
								_ = resp.Body.Close()
								recordErr("%s expected 200 SSE, got %d", reqID, resp.StatusCode)
								return
							}

							br := bufio.NewReader(resp.Body)
							// Read chunk #1 synchronously so stream is guaranteed active before race.
							var part1 strings.Builder
							gotChunk1 := false
							for {
								line, rerr := br.ReadString('\n')
								part1.WriteString(line)
								if rerr != nil {
									_ = resp.Body.Close()
									recordErr("%s failed reading chunk1: %v", reqID, rerr)
									return
								}
								if strings.Contains(line, `"chunk1"`) {
									gotChunk1 = true
									continue
								}
								if gotChunk1 && strings.TrimRight(line, "\r\n") == "" {
									break
								}
							}
							close(gate.chunk1Ack)
							select {
							case <-gate.readyForRace:
							case <-time.After(3 * time.Second):
								_ = resp.Body.Close()
								recordErr("%s timed out waiting for readyForRace", reqID)
								return
							}

							// Simultaneously release cancel and backend [DONE]+EOF from a shared barrier.
							startRace := make(chan struct{})
							var racerWG sync.WaitGroup
							racerWG.Add(2)
							go func() {
								defer racerWG.Done()
								<-startRace
								if i%3 == 1 {
									time.Sleep(time.Duration(1+i%4) * 150 * time.Microsecond)
								}
								gate.releaseFinish()
							}()
							go func() {
								defer racerWG.Done()
								<-startRace
								if i%3 == 2 {
									time.Sleep(time.Duration(i%4) * 50 * time.Microsecond)
								}
								if mode == "explicit_delete" {
									delReq, err := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
									if err != nil {
										recordErr("%s new DELETE: %v", reqID, err)
										return
									}
									delResp, err := client.Do(delReq)
									if err != nil {
										recordErr("%s DELETE err: %v", reqID, err)
										return
									}
									_ = delResp.Body.Close()
									if delResp.StatusCode != http.StatusOK && delResp.StatusCode != http.StatusNotFound {
										recordErr("%s unexpected DELETE status %d", reqID, delResp.StatusCode)
									}
								} else {
									_ = resp.Body.Close()
									cancelClient()
								}
							}()
							close(startRace)

							if mode == "explicit_delete" {
								rest, rerr := io.ReadAll(br)
								_ = resp.Body.Close()
								racerWG.Wait()
								if rerr != nil {
									recordErr("%s ReadAll failed: %v", reqID, rerr)
									return
								}
								full := part1.String() + string(rest)
								bodyMu.Lock()
								streamBodies[reqID] = full
								bodyMu.Unlock()
							} else {
								racerWG.Wait()
								_ = resp.Body.Close()
							}
						}(idx, id, g)
					}
					waitWG(t, &waveWG, 5*time.Second, fmt.Sprintf("%s simultaneous race wave %d", mode, base))
				}

				assertDrained(t, gw, gwSrv, handlerWG, backendWG, backendActive)

				errMu.Lock()
				if len(errs) > 0 {
					t.Fatalf("simultaneous_race errors:\n%s", strings.Join(errs, "\n"))
				}
				errMu.Unlock()

				counts, states := finalizeInfo()
				if len(counts) != total {
					t.Fatalf("expected exactly %d finalized IDs, got %d (%+v)", total, len(counts), counts)
				}

				completedN := 0
				canceledN := 0
				for _, id := range expectedIDs {
					cnt, ok := counts[id]
					if !ok || cnt != 1 {
						t.Fatalf("ID %s expected finalize count == 1, got ok=%v count=%d", id, ok, cnt)
					}
					st := states[id]
					switch st {
					case lifecycle.StateCompleted:
						completedN++
					case lifecycle.StateCanceledStreaming:
						canceledN++
					default:
						t.Fatalf("ID %s finalized in forbidden state %s (only completed or canceled_streaming allowed)", id, st)
					}

					if mode == "explicit_delete" {
						bodyMu.Lock()
						full := streamBodies[id]
						bodyMu.Unlock()
						hasDone := strings.Contains(full, "data: [DONE]")
						hasErr := strings.Contains(full, "event: error")
						if hasDone && hasErr {
							t.Fatalf("ID %s emitted contradictory BOTH data: [DONE] and event: error:\n%q", id, full)
						}
						if st == lifecycle.StateCompleted && (!hasDone || hasErr) {
							t.Fatalf("ID %s state=completed expected [DONE] without error, got %q", id, full)
						}
						if st == lifecycle.StateCanceledStreaming && (!hasErr || hasDone) {
							t.Fatalf("ID %s state=canceled_streaming expected event: error without [DONE], got %q", id, full)
						}
					}
				}
				if completedN+canceledN != total {
					t.Fatalf("expected completed(%d) + canceled_streaming(%d) == %d", completedN, canceledN, total)
				}
				t.Logf("%s simultaneous_race: completed=%d canceled_streaming=%d (total=%d)", mode, completedN, canceledN, total)

				mt := scrapeMetrics(t, gwSrv.URL)
				if got := metricFloatOrZero(t, mt, `infergate_requests_total{terminal_state="completed"}`); int(got) != completedN {
					t.Fatalf("Prometheus completed=%v, want %d", got, completedN)
				}
				if got := metricFloatOrZero(t, mt, `infergate_requests_total{terminal_state="canceled_streaming"}`); int(got) != canceledN {
					t.Fatalf("Prometheus canceled_streaming=%v, want %d", got, canceledN)
				}
			})
		})
	}
}

// TestStep1PerRequestUniquenessAndJointDrain runs a real mockbackend (RespectCancel=true,
// MaxSlots=2) with HTTPDriver (maxQueueSize=4) and a fixed-clock ratelimit.Limiter to verify:
//  1. Pre-registration malformed body (400) and duplicate ID (409) cleanly outside batch N.
//  2. Exact per-ID finalize uniqueness (every ID in expectedIDs finalized strictly once; 0 missing/extra/dup).
//  3. Strict scenario-allowed terminal states and exact Prometheus infergate_requests_total match.
//  4. Confirmed non-zero occupancy during execution.
//  5. Simultaneous post-drain zero across Scheduler InFlight/Queued, Registry ActiveCount,
//     mockbackend ActiveSlots, and Prometheus running/queued gauges.
//  6. Exact analytical RPM & TPM balance check with fixed clock (100% refund of un-dispatched
//     429/499 reservations + exact reconciliation of dispatched requests).
//  7. Fresh follow-up request succeeds (200) and drains all occupancies back to 0.
func TestStep1PerRequestUniquenessAndJointDrain(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      2,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   5,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	const (
		initialRPM = 100
		initialTPM = 10000
		reserveCap = 200
	)
	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(initialRPM, initialTPM, reserveCap, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	type finRecord struct {
		count      int
		state      lifecycle.State
		dispatched bool
		chunks     int64
	}
	var finMu sync.Mutex
	var batchStarted atomic.Bool
	preRecords := map[string]*finRecord{}
	batchRecords := map[string]*finRecord{}
	postRecords := map[string]*finRecord{}
	var postPhase atomic.Bool

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithPolicy("virtual_deadline"),
		WithScheduler(scheduler.New(2, 4, scheduler.NewVirtualDeadlineQueue())),
		WithRateLimiter(limiter),
		WithForwardMockHeaders(true),
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      5000,
			TTFTTimeoutMs:       5000,
			StreamIdleTimeoutMs: 5000,
			MaxRequestTimeoutMs: 15000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			finMu.Lock()
			defer finMu.Unlock()
			target := preRecords
			if postPhase.Load() {
				target = postRecords
			} else if batchStarted.Load() {
				target = batchRecords
			}
			rec, ok := target[rc.ID]
			if !ok {
				rec = &finRecord{}
				target[rc.ID] = rec
			}
			rec.count++
			rec.state = rc.TerminalState()
			rec.dispatched = !rc.DispatchedAt().IsZero()
			rec.chunks = rc.Chunks()
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)

	var handlerWG sync.WaitGroup
	gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
	defer gwSrv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 32,
		},
	}
	defer client.CloseIdleConnections()

	assertAllSixZero := func(stage string) {
		t.Helper()
		waitWG(t, &handlerWG, 5*time.Second, stage+" gateway handlers")
		waitForCondition(t, 3*time.Second, stage+" simultaneous zero across all 6 occupancy indicators", func() bool {
			st := gw.Scheduler().Stats()
			if st.InFlight != 0 || st.Queued != 0 {
				return false
			}
			if gw.Registry().ActiveCount() != 0 {
				return false
			}
			if mock.Stats().ActiveSlots != 0 {
				return false
			}
			mt := scrapeMetrics(t, gwSrv.URL)
			return metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) == 0 &&
				metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) == 0
		})
		// Final simultaneous point-in-time assertion across all 6 indicators.
		st := gw.Scheduler().Stats()
		activeReg := gw.Registry().ActiveCount()
		mockSlots := mock.Stats().ActiveSlots
		mt := scrapeMetrics(t, gwSrv.URL)
		promRun := metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`)
		promQ := metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`)
		if st.InFlight != 0 || st.Queued != 0 || activeReg != 0 || mockSlots != 0 || promRun != 0 || promQ != 0 {
			t.Fatalf("%s non-zero occupancy after drain: sched=%+v registry=%d mockSlots=%d promRunning=%v promQueued=%v",
				stage, st, activeReg, mockSlots, promRun, promQ)
		}
	}

	// --- Phase 0: Pre-registration malformed body (400) & duplicate ID (409) outside batch N ---
	badReq, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader("{malformed-json"))
	if err != nil {
		t.Fatal(err)
	}
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("X-Request-ID", "pre_malformed_400")
	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("malformed POST failed: %v", err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest || parseErrorCode(t, badBody) != "invalid_request" {
		t.Fatalf("expected 400 invalid_request for malformed body, got status=%d body=%s", badResp.StatusCode, string(badBody))
	}
	snapAfter400 := limiter.Snapshot()
	if math.Abs(snapAfter400.RPMTokens-initialRPM) > 1e-6 || math.Abs(snapAfter400.TPMTokens-initialTPM) > 1e-6 {
		t.Fatalf("malformed 400 must not touch limiter buckets: got %+v", snapAfter400)
	}

	// Duplicate ID (409): hold 1 live streaming request, issue duplicate ID -> 409, then cancel holder cleanly.
	const dupID = "pre_dup_holder"
	dupBodyStr := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"dup holder prompt"}]}`
	dupReq, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(dupBodyStr))
	if err != nil {
		t.Fatal(err)
	}
	dupReq.Header.Set("Content-Type", "application/json")
	dupReq.Header.Set("X-Request-ID", dupID)
	dupReq.Header.Set("X-Mock-TTFT-Ms", "5")
	dupReq.Header.Set("X-Mock-Token-Interval-Ms", "30")
	dupReq.Header.Set("X-Mock-Tokens", "80")

	dupResp, err := client.Do(dupReq)
	if err != nil {
		t.Fatalf("dup holder POST failed: %v", err)
	}
	if dupResp.StatusCode != http.StatusOK {
		_ = dupResp.Body.Close()
		t.Fatalf("dup holder expected 200, got %d", dupResp.StatusCode)
	}
	dupBR := bufio.NewReader(dupResp.Body)
	_ = readSSEUntil(t, dupBR, `"t0 "`, true, 2*time.Second)

	dup2Req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(dupBodyStr))
	if err != nil {
		t.Fatal(err)
	}
	dup2Req.Header.Set("Content-Type", "application/json")
	dup2Req.Header.Set("X-Request-ID", dupID)
	dup2Resp, err := client.Do(dup2Req)
	if err != nil {
		t.Fatalf("duplicate ID POST failed: %v", err)
	}
	dup2Body, _ := io.ReadAll(dup2Resp.Body)
	_ = dup2Resp.Body.Close()
	if dup2Resp.StatusCode != http.StatusConflict || parseErrorCode(t, dup2Body) != "duplicate_request_id" {
		t.Fatalf("expected 409 duplicate_request_id, got status=%d body=%s", dup2Resp.StatusCode, string(dup2Body))
	}

	delDupReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+dupID, nil)
	delDupResp, err := client.Do(delDupReq)
	if err != nil {
		t.Fatalf("DELETE dup holder failed: %v", err)
	}
	_ = delDupResp.Body.Close()
	_, _ = io.Copy(io.Discard, dupBR)
	_ = dupResp.Body.Close()

	assertAllSixZero("pre-phase")

	finMu.Lock()
	_, malformedExists := preRecords["pre_malformed_400"]
	dupRecCopy, dupOK := preRecords[dupID]
	var dupRecVal finRecord
	if dupOK && dupRecCopy != nil {
		dupRecVal = *dupRecCopy
	}
	finMu.Unlock()
	if malformedExists {
		t.Fatalf("malformed 400 request must not be finalized")
	}
	if !dupOK || dupRecVal.count != 1 || dupRecVal.state != lifecycle.StateCanceledStreaming {
		t.Fatalf("dup holder expected finalize count=1 state=canceled_streaming, got ok=%v rec=%+v", dupOK, dupRecVal)
	}
	preDupChunks := dupRecVal.chunks

	preDupExpectedTPM := float64(initialTPM - scheduler.EstimatePromptTokens([]byte(dupBodyStr)) - int(preDupChunks))
	snapBeforeBatch := limiter.Snapshot()
	if math.Abs(snapBeforeBatch.RPMTokens-float64(initialRPM-1)) > 1e-6 || math.Abs(snapBeforeBatch.TPMTokens-preDupExpectedTPM) > 1e-6 {
		t.Fatalf("pre-phase limiter mismatch: got %+v, want RPM=%d TPM=%v (dup chunks=%d)",
			snapBeforeBatch, initialRPM-1, preDupExpectedTPM, preDupChunks)
	}

	// --- Phase 1: Batch of N=10 unique pre-generated valid IDs ---
	batchStarted.Store(true)

	type batchScenario struct {
		id           string
		body         string
		includeUsage bool
		mockTokens   int
		allowed      map[lifecycle.State]bool
	}
	slowStreamBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"slow streaming request for cancel"}]}`
	queuedCancelBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"queued request to be cancelled"}]}`
	queuedCompleteBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"queued request that completes"}]}`
	overflowBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"overflow request rejected queue full"}]}`
	directNoUsageBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"direct completed stream without usage"}]}`
	directWithUsageBody := `{"model":"mock","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"direct completed stream with usage"}]}`

	scenarios := []batchScenario{
		{id: "uniq_stream_cancel_1", body: slowStreamBody, mockTokens: 80, allowed: map[lifecycle.State]bool{lifecycle.StateCanceledStreaming: true}},
		{id: "uniq_stream_cancel_2", body: slowStreamBody, mockTokens: 80, allowed: map[lifecycle.State]bool{lifecycle.StateCanceledStreaming: true}},
		{id: "uniq_queue_cancel_1", body: queuedCancelBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateCanceledInQueue: true}},
		{id: "uniq_queue_cancel_2", body: queuedCancelBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateCanceledInQueue: true}},
		{id: "uniq_queue_complete_1", body: queuedCompleteBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateCompleted: true}},
		{id: "uniq_queue_complete_2", body: queuedCompleteBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateCompleted: true}},
		{id: "uniq_overflow_1", body: overflowBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateRejectedQueueFull: true}},
		{id: "uniq_overflow_2", body: overflowBody, mockTokens: 5, allowed: map[lifecycle.State]bool{lifecycle.StateRejectedQueueFull: true}},
		{id: "uniq_direct_complete_1", body: directNoUsageBody, mockTokens: 4, allowed: map[lifecycle.State]bool{lifecycle.StateCompleted: true}},
		{id: "uniq_direct_complete_2", body: directWithUsageBody, includeUsage: true, mockTokens: 6, allowed: map[lifecycle.State]bool{lifecycle.StateCompleted: true}},
	}
	scenarioByID := make(map[string]batchScenario, len(scenarios))
	for _, sc := range scenarios {
		scenarioByID[sc.id] = sc
	}

	var peakInFlight, peakQueued, mockActiveSeen int64
	sampleOccupancy := func() {
		st := gw.Scheduler().Stats()
		if int64(st.InFlight) > peakInFlight {
			peakInFlight = int64(st.InFlight)
		}
		if int64(st.Queued) > peakQueued {
			peakQueued = int64(st.Queued)
		}
		if ms := mock.Stats().ActiveSlots; ms > mockActiveSeen {
			mockActiveSeen = ms
		}
	}

	// 1a. Start 2 slow streaming requests to occupy MaxSlots=2.
	type liveStream struct {
		id   string
		resp *http.Response
		br   *bufio.Reader
	}
	liveStreams := make([]*liveStream, 0, 2)
	for _, id := range []string{"uniq_stream_cancel_1", "uniq_stream_cancel_2"} {
		sc := scenarioByID[id]
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(sc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", sc.id)
		req.Header.Set("X-Mock-TTFT-Ms", "5")
		req.Header.Set("X-Mock-Token-Interval-Ms", "40")
		req.Header.Set("X-Mock-Tokens", strconv.Itoa(sc.mockTokens))

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s POST failed: %v", id, err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("%s expected 200 SSE, got %d", id, resp.StatusCode)
		}
		br := bufio.NewReader(resp.Body)
		_ = readSSEUntil(t, br, `"t0 "`, true, 2*time.Second)
		liveStreams = append(liveStreams, &liveStream{id: id, resp: resp, br: br})
	}
	waitForCondition(t, 2*time.Second, "2 mock slots active", func() bool {
		sampleOccupancy()
		return gw.Scheduler().Stats().InFlight == 2 && mock.Stats().ActiveSlots == 2
	})

	// 1b. Fill all Q=4 queue slots (2 will be canceled in queue, 2 will later complete).
	type asyncResult struct {
		id     string
		status int
		body   []byte
		err    error
	}
	var batchWG sync.WaitGroup
	asyncResCh := make(chan asyncResult, 16)
	launchQueued := func(id string) {
		sc := scenarioByID[id]
		batchWG.Add(1)
		go func() {
			defer batchWG.Done()
			req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(sc.body))
			if err != nil {
				asyncResCh <- asyncResult{id: id, err: err}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", sc.id)
			req.Header.Set("X-Mock-TTFT-Ms", "2")
			req.Header.Set("X-Mock-Token-Interval-Ms", "2")
			req.Header.Set("X-Mock-Tokens", strconv.Itoa(sc.mockTokens))
			resp, err := client.Do(req)
			if err != nil {
				asyncResCh <- asyncResult{id: id, err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			asyncResCh <- asyncResult{id: id, status: resp.StatusCode, body: b, err: rerr}
		}()
	}

	queuedOrder := []string{"uniq_queue_cancel_1", "uniq_queue_cancel_2", "uniq_queue_complete_1", "uniq_queue_complete_2"}
	for i, qid := range queuedOrder {
		launchQueued(qid)
		wantQ := i + 1
		waitForCondition(t, 2*time.Second, fmt.Sprintf("queue reaches %d for %s", wantQ, qid), func() bool {
			sampleOccupancy()
			return gw.Scheduler().Stats().Queued == wantQ
		})
	}
	// Confirm non-zero occupancy across Scheduler, Registry, Mock, and Prometheus.
	waitForCondition(t, 2*time.Second, "full non-zero occupancy (2 running, 4 queued, 6 active, 2 mock slots)", func() bool {
		sampleOccupancy()
		st := gw.Scheduler().Stats()
		if st.InFlight != 2 || st.Queued != 4 || gw.Registry().ActiveCount() != 6 || mock.Stats().ActiveSlots != 2 {
			return false
		}
		mt := scrapeMetrics(t, gwSrv.URL)
		return metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) == 2 &&
			metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) == 4
	})

	// 1c. Send 2 overflow requests -> both must fail with HTTP 429 queue_full.
	for _, oid := range []string{"uniq_overflow_1", "uniq_overflow_2"} {
		sc := scenarioByID[oid]
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(sc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", sc.id)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s POST failed: %v", oid, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests || parseErrorCode(t, b) != "queue_full" {
			t.Fatalf("%s expected 429 queue_full, got status=%d body=%s", oid, resp.StatusCode, string(b))
		}
	}

	// 1d. Cancel the 2 queued-cancel requests via DELETE.
	for _, qcid := range []string{"uniq_queue_cancel_1", "uniq_queue_cancel_2"} {
		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+qcid, nil)
		delResp, err := client.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE %s failed: %v", qcid, err)
		}
		var delBody map[string]any
		_ = json.NewDecoder(delResp.Body).Decode(&delBody)
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK || delBody["cancelled"] != true || delBody["previous_state"] != "queued" {
			t.Fatalf("DELETE %s expected 200 previous_state=queued, got %d body=%+v", qcid, delResp.StatusCode, delBody)
		}
	}
	waitForCondition(t, 2*time.Second, "queued drops to 2 after 2 queued cancels", func() bool {
		return gw.Scheduler().Stats().Queued == 2
	})

	// 1e. Cancel the 2 live streaming requests via DELETE; read remainder to verify SSE error without [DONE].
	for _, ls := range liveStreams {
		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+ls.id, nil)
		delResp, err := client.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE %s failed: %v", ls.id, err)
		}
		var delBody map[string]any
		_ = json.NewDecoder(delResp.Body).Decode(&delBody)
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK || delBody["cancelled"] != true || delBody["previous_state"] != "running" {
			t.Fatalf("DELETE %s expected 200 previous_state=running, got %d body=%+v", ls.id, delResp.StatusCode, delBody)
		}
		rest, rerr := io.ReadAll(ls.br)
		_ = ls.resp.Body.Close()
		if rerr != nil {
			t.Fatalf("%s ReadAll after DELETE failed: %v", ls.id, rerr)
		}
		if !strings.Contains(string(rest), "event: error") || strings.Contains(string(rest), "[DONE]") {
			t.Fatalf("%s expected event: error without [DONE], got %q", ls.id, string(rest))
		}
	}

	// Wait for the 2 queued-cancel + 2 queued-complete requests to finish.
	waitWG(t, &batchWG, 5*time.Second, "queued batch requests")
	close(asyncResCh)
	for res := range asyncResCh {
		if res.err != nil {
			t.Fatalf("%s error: %v", res.id, res.err)
		}
		switch res.id {
		case "uniq_queue_cancel_1", "uniq_queue_cancel_2":
			if res.status != statusClientClosedRequest {
				t.Fatalf("%s expected 499, got %d body=%s", res.id, res.status, string(res.body))
			}
		case "uniq_queue_complete_1", "uniq_queue_complete_2":
			if res.status != http.StatusOK || !strings.Contains(string(res.body), "data: [DONE]") {
				t.Fatalf("%s expected 200 with [DONE], got %d body=%s", res.id, res.status, string(res.body))
			}
		}
	}

	// 1f. Send 2 direct completed requests (one without usage, one with include_usage=true).
	for _, did := range []string{"uniq_direct_complete_1", "uniq_direct_complete_2"} {
		sc := scenarioByID[did]
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(sc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", sc.id)
		req.Header.Set("X-Mock-TTFT-Ms", "2")
		req.Header.Set("X-Mock-Token-Interval-Ms", "2")
		req.Header.Set("X-Mock-Tokens", strconv.Itoa(sc.mockTokens))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s POST failed: %v", did, err)
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(b), "data: [DONE]") {
			t.Fatalf("%s expected 200 [DONE], got status=%d err=%v body=%s", did, resp.StatusCode, rerr, string(b))
		}
	}

	// --- Verification 4 & 5: Non-zero occupancy confirmed & simultaneous post-drain zero across all 6 ---
	if peakInFlight != 2 || peakQueued != 4 || mockActiveSeen != 2 {
		t.Fatalf("expected confirmed non-zero peak occupancy (inFlight=2, queued=4, mockSlots=2), got (%d, %d, %d)",
			peakInFlight, peakQueued, mockActiveSeen)
	}
	assertAllSixZero("post-batch")

	// --- Verification 1, 2, 3, 6: Exact ID set, strict terminal states, Prometheus tallies, exact RPM/TPM balance ---
	finMu.Lock()
	batchSnapshot := make(map[string]finRecord, len(batchRecords))
	for id, rec := range batchRecords {
		batchSnapshot[id] = *rec
	}
	finMu.Unlock()

	if len(batchSnapshot) != len(scenarios) {
		t.Fatalf("exact ID set size mismatch: got %d finalized IDs, want %d (%+v)", len(batchSnapshot), len(scenarios), batchSnapshot)
	}
	tally := map[lifecycle.State]int{}
	dispatchedCount := 0
	dispatchedActualTokens := 0
	for _, sc := range scenarios {
		rec, ok := batchSnapshot[sc.id]
		if !ok {
			t.Fatalf("missing finalized ID %q in batch records", sc.id)
		}
		if rec.count != 1 {
			t.Fatalf("ID %q finalized %d times, want strictly 1", sc.id, rec.count)
		}
		if !sc.allowed[rec.state] {
			t.Fatalf("ID %q finalized in disallowed state %s (allowed: %+v)", sc.id, rec.state, sc.allowed)
		}
		tally[rec.state]++

		if rec.dispatched {
			dispatchedCount++
			if rec.state == lifecycle.StateCompleted && rec.chunks != int64(sc.mockTokens) {
				t.Fatalf("ID %q expected %d forwarded chunks on completion, got %d", sc.id, sc.mockTokens, rec.chunks)
			}
			if rec.state == lifecycle.StateCanceledStreaming && (rec.chunks < 1 || rec.chunks >= int64(sc.mockTokens)) {
				t.Fatalf("ID %q expected partial chunks in [1,%d) on streaming cancel, got %d", sc.id, sc.mockTokens, rec.chunks)
			}
			actualPrompt := scheduler.EstimatePromptTokens([]byte(sc.body))
			actualComp := int(rec.chunks)
			if sc.includeUsage && rec.state == lifecycle.StateCompleted {
				// mockbackend emits usage.prompt_tokens = len(body)/4 + 1 and usage.completion_tokens = totalTokens.
				actualPrompt = len(sc.body)/4 + 1
				actualComp = sc.mockTokens
			}
			dispatchedActualTokens += actualPrompt + actualComp
		}
	}
	// Verify no unexpected extra keys in batchSnapshot.
	for id := range batchSnapshot {
		if _, ok := scenarioByID[id]; !ok {
			t.Fatalf("unexpected extra finalized ID %q outside expectedIDs", id)
		}
	}
	if mock.Stats().SavedTokens == 0 {
		t.Fatalf("expected RespectCancel mockbackend to save tokens on canceled streams, got %+v", mock.Stats())
	}

	if dispatchedCount != 6 {
		t.Fatalf("expected exactly 6 dispatched requests in batch (4 completed + 2 canceled_streaming), got %d", dispatchedCount)
	}

	// Prometheus infergate_requests_total must match tallied counts (+ 1 pre-phase canceled_streaming from dup holder).
	mt := scrapeMetrics(t, gwSrv.URL)
	expectedProm := map[lifecycle.State]int{
		lifecycle.StateCompleted:          tally[lifecycle.StateCompleted],
		lifecycle.StateCanceledStreaming:  tally[lifecycle.StateCanceledStreaming] + 1, // +1 pre_dup_holder
		lifecycle.StateCanceledInQueue:    tally[lifecycle.StateCanceledInQueue],
		lifecycle.StateRejectedQueueFull:  tally[lifecycle.StateRejectedQueueFull],
		lifecycle.StateRejectedRateLimit:  0,
		lifecycle.StateQueueTimeout:       0,
		lifecycle.StateTTFTTimeout:        0,
		lifecycle.StateStreamIdleTimeout:  0,
		lifecycle.StateMaxDurationTimeout: 0,
		lifecycle.StateUpstreamError:      0,
	}
	for state, want := range expectedProm {
		got := metricFloatOrZero(t, mt, fmt.Sprintf(`infergate_requests_total{terminal_state=%q}`, state.String()))
		if int(got) != want {
			t.Fatalf("Prometheus infergate_requests_total{terminal_state=%q} = %v, want %d", state.String(), got, want)
		}
	}

	// Exact fixed-clock rate limiter analytical balance check.
	// Proves 100% refund of all 4 un-dispatched (2x 429 queue_full + 2x 499 canceled_in_queue)
	// and exact reconciliation of all 6 dispatched requests.
	snapAfterBatch := limiter.Snapshot()
	wantRPM := snapBeforeBatch.RPMTokens - float64(dispatchedCount)
	wantTPM := snapBeforeBatch.TPMTokens - float64(dispatchedActualTokens)
	if math.Abs(snapAfterBatch.RPMTokens-wantRPM) > 1e-6 || math.Abs(snapAfterBatch.TPMTokens-wantTPM) > 1e-6 {
		t.Fatalf("fixed-clock rate limiter balance mismatch: got RPM=%.6f TPM=%.6f, want RPM=%.6f TPM=%.6f (before=%+v dispatched=%d actualTokens=%d)",
			snapAfterBatch.RPMTokens, snapAfterBatch.TPMTokens, wantRPM, wantTPM, snapBeforeBatch, dispatchedCount, dispatchedActualTokens)
	}

	// --- Verification 7: Fresh follow-up request succeeds (200) and drains all 6 occupancies back to 0 ---
	postPhase.Store(true)
	followupBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"fresh post-drain followup"}]}`
	fReq, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(followupBody))
	if err != nil {
		t.Fatal(err)
	}
	fReq.Header.Set("Content-Type", "application/json")
	fReq.Header.Set("X-Request-ID", "post_followup_ok")
	fReq.Header.Set("X-Mock-TTFT-Ms", "2")
	fReq.Header.Set("X-Mock-Token-Interval-Ms", "2")
	fReq.Header.Set("X-Mock-Tokens", "3")
	fResp, err := client.Do(fReq)
	if err != nil {
		t.Fatalf("follow-up POST failed: %v", err)
	}
	fBytes, rerr := io.ReadAll(fResp.Body)
	_ = fResp.Body.Close()
	if rerr != nil || fResp.StatusCode != http.StatusOK || !strings.Contains(string(fBytes), "data: [DONE]") {
		t.Fatalf("follow-up expected 200 [DONE], got status=%d err=%v body=%s", fResp.StatusCode, rerr, string(fBytes))
	}

	assertAllSixZero("post-followup")

	finMu.Lock()
	fPtr := postRecords["post_followup_ok"]
	var fRec finRecord
	fOK := fPtr != nil
	if fOK {
		fRec = *fPtr
	}
	finMu.Unlock()
	if !fOK || fRec.count != 1 || fRec.state != lifecycle.StateCompleted || fRec.chunks != 3 {
		t.Fatalf("follow-up expected count=1 state=completed chunks=3, got ok=%v rec=%+v", fOK, fRec)
	}
	snapFinal := limiter.Snapshot()
	wantFinalRPM := wantRPM - 1
	wantFinalTPM := wantTPM - float64(scheduler.EstimatePromptTokens([]byte(followupBody))+3)
	if math.Abs(snapFinal.RPMTokens-wantFinalRPM) > 1e-6 || math.Abs(snapFinal.TPMTokens-wantFinalTPM) > 1e-6 {
		t.Fatalf("follow-up rate limiter mismatch: got %+v, want RPM=%.6f TPM=%.6f", snapFinal, wantFinalRPM, wantFinalTPM)
	}
}

// Regression test for truncated SSE stream ending at clean HTTP response body EOF without data: [DONE].
// Aligns gateway completion semantics with cmd/inferbench: partial content without [DONE] must keep
// the already-committed HTTP 200, emit exactly one SSE error event (no fabricated [DONE]), finalize as
// StateUpstreamError, drain scheduler/registry/gauges cleanly, and allow subsequent requests to reuse slots.
func TestStep3TruncatedSSEEOFReportsUpstreamError(t *testing.T) {
	cases := []struct {
		name           string
		emitDone       bool
		trailingNewln  bool
		wantState      lifecycle.State
		wantCompleted  float64
		wantUpstreamEr float64
		wantSSEError   bool
		wantDone       bool
	}{
		{
			name:           "normal_done",
			emitDone:       true,
			trailingNewln:  true,
			wantState:      lifecycle.StateCompleted,
			wantCompleted:  1,
			wantUpstreamEr: 0,
			wantSSEError:   false,
			wantDone:       true,
		},
		{
			name:           "partial_content_eof_without_done",
			emitDone:       false,
			trailingNewln:  true,
			wantState:      lifecycle.StateUpstreamError,
			wantCompleted:  0,
			wantUpstreamEr: 1,
			wantSSEError:   true,
			wantDone:       false,
		},
		{
			name:           "partial_content_eof_no_trailing_newline",
			emitDone:       false,
			trailingNewln:  false,
			wantState:      lifecycle.StateUpstreamError,
			wantCompleted:  0,
			wantUpstreamEr: 1,
			wantSSEError:   true,
			wantDone:       false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mode atomic.Int32 // 0 = test case payload, 1 = reuse follow-up normal [DONE]
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				if mode.Load() == 1 {
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"reuse\"}}]}\n\n")
					flusher.Flush()
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
					flusher.Flush()
					return
				}
				if tc.trailingNewln {
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
				} else {
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}")
				}
				flusher.Flush()
				if tc.emitDone {
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
					flusher.Flush()
				}
			}))
			defer backend.Close()

			var finMu sync.Mutex
			finCounts := make(map[string]int)
			finStates := make(map[string]lifecycle.State)
			gw := NewHTTPDriver(backend.URL, "/health", true,
				WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
				WithTimeouts(config.TimeoutsConfig{
					QueueTimeoutMs:      2000,
					TTFTTimeoutMs:       2000,
					StreamIdleTimeoutMs: 2000,
					MaxRequestTimeoutMs: 5000,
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

			srv := httptest.NewServer(gw.Handler())
			defer srv.Close()

			req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", "req_eof_"+tc.name)
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			bodyBytes, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			body := string(bodyBytes)

			if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"partial"`) {
				t.Fatalf("expected committed HTTP 200 containing partial chunk, got status=%d body=%q", resp.StatusCode, body)
			}

			// Wait briefly for handler defers to finish releasing slot/registry.
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				st := gw.Scheduler().Stats()
				if st.InFlight == 0 && st.Queued == 0 && gw.Registry().ActiveCount() == 0 {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}

			finMu.Lock()
			gotCount := finCounts["req_eof_"+tc.name]
			gotState := finStates["req_eof_"+tc.name]
			finMu.Unlock()
			if gotCount != 1 {
				t.Fatalf("expected finalize count=1, got %d", gotCount)
			}
			if gotState != tc.wantState {
				t.Fatalf("expected terminal state %s, got %s (body=%q)", tc.wantState, gotState, body)
			}
			if errEvents := strings.Count(body, "event: error"); (errEvents == 1) != tc.wantSSEError {
				t.Fatalf("unexpected SSE error count=%d (wantSSEError=%v) body=%q", errEvents, tc.wantSSEError, body)
			}
			if tc.wantSSEError && !strings.Contains(body, "\n\nevent: error\ndata: ") {
				t.Fatalf("expected standalone SSE event: error block separated by blank line, got %q", body)
			}
			if strings.Contains(body, "data: [DONE]") != tc.wantDone {
				t.Fatalf("unexpected [DONE] presence (want=%v) body=%q", tc.wantDone, body)
			}

			// Verify metrics and zero occupancy post-drain.
			mText := scrapeMetrics(t, srv.URL)
			if got := metricFloatOrZero(t, mText, `infergate_requests_total{terminal_state="completed"}`); got != tc.wantCompleted {
				t.Fatalf("completed metric=%v, want %v", got, tc.wantCompleted)
			}
			if got := metricFloatOrZero(t, mText, `infergate_requests_total{terminal_state="upstream_error"}`); got != tc.wantUpstreamEr {
				t.Fatalf("upstream_error metric=%v, want %v", got, tc.wantUpstreamEr)
			}
			if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 {
				t.Fatalf("scheduler not drained: %+v", st)
			}
			if active := gw.Registry().ActiveCount(); active != 0 {
				t.Fatalf("registry not drained: active=%d", active)
			}
			if got := metricFloat(t, mText, `infergate_inflight_requests{stage="running"}`); got != 0 {
				t.Fatalf("running gauge=%v, want 0", got)
			}
			if got := metricFloat(t, mText, `infergate_inflight_requests{stage="queued"}`); got != 0 {
				t.Fatalf("queued gauge=%v, want 0", got)
			}

			// Verify slot reuse works cleanly after truncated stream.
			mode.Store(1)
			r2, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			r2.Header.Set("Content-Type", "application/json")
			r2.Header.Set("X-Request-ID", "req_reuse_"+tc.name)
			resp2, err := srv.Client().Do(r2)
			if err != nil {
				t.Fatal(err)
			}
			b2, err := io.ReadAll(resp2.Body)
			_ = resp2.Body.Close()
			if err != nil || resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "data: [DONE]") {
				t.Fatalf("slot reuse failed: status=%d err=%v body=%q", resp2.StatusCode, err, string(b2))
			}
			finMu.Lock()
			reuseState := finStates["req_reuse_"+tc.name]
			reuseCount := finCounts["req_reuse_"+tc.name]
			finMu.Unlock()
			if reuseCount != 1 || reuseState != lifecycle.StateCompleted {
				t.Fatalf("reuse expected count=1 completed, got count=%d state=%s", reuseCount, reuseState)
			}
		})
	}
}
