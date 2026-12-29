package upstream

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/ratelimit"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

// P0 #1: Race StartHealthLoop writing d.unhealthyThreshold against concurrent /v1/models
// and /v1/chat/completions hitting 5xx and dial failures.
func TestUnhealthyThresholdRaceWithStartHealthLoop(t *testing.T) {
	var return500 atomic.Bool
	return500.Store(true)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if return500.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithUnhealthyThreshold(100),
		WithHalfOpenAfter(5*time.Millisecond),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	// Concurrently start/stop StartHealthLoop (writes d.unhealthyThreshold under healthMu)
	// while handlers hit 5xx errors and call recordUpstreamFailure(0).
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(th int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
			defer cancel()
			gw.StartHealthLoop(ctx, 10*time.Millisecond, th)
		}(50 + i)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if id%2 == 0 {
					r, err := http.Get(gwSrv.URL + "/v1/models")
					if err == nil {
						_, _ = io.Copy(io.Discard, r.Body)
						_ = r.Body.Close()
					}
				} else {
					r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
						strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
					if err == nil {
						_, _ = io.Copy(io.Discard, r.Body)
						_ = r.Body.Close()
					}
				}
			}
		}(i)
	}
	wg.Wait()

	// Also race StartHealthLoop against dial errors (closed upstream server).
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	gwDial := NewHTTPDriver(closedURL, "/health", true, WithUnhealthyThreshold(50))
	defer gwDial.CloseIdleConnections()
	gwDial.recordUpstreamSuccess()
	gwDialSrv := httptest.NewServer(gwDial.Handler())
	defer gwDialSrv.Close()

	var wg2 sync.WaitGroup
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		gwDial.StartHealthLoop(ctx, 10*time.Millisecond, 25)
	}()
	for i := 0; i < 6; i++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			r, err := http.Post(gwDialSrv.URL+"/v1/chat/completions", "application/json",
				strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
			if err == nil {
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
			}
		}()
	}
	wg2.Wait()
}

// P0 #2: Mid-stream error followed by EOF-terminated `data: [DONE]` WITHOUT trailing `\n`
// with StreamIdleTimeoutMs=0 must NOT deadlock or leak slots/registry/reservations.
func TestMidStreamErrorEOFTerminatedDONEWithoutNewlineNoDeadlock(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
		_, _ = io.WriteString(w, "event: error\ndata: {\"error\":{\"message\":\"boom\"}}\n\n")
		// Intentionally NO trailing newline before EOF!
		_, _ = io.WriteString(w, "data: [DONE]")
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       1000,
			StreamIdleTimeoutMs: 0, // Disabled idle timeout -> would deadlock forever before P0 #2 fix!
			MaxRequestTimeoutMs: 5000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	done := make(chan struct {
		body string
		err  error
	}, 1)
	go func() {
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			done <- struct {
				body string
				err  error
			}{err: err}
			return
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		done <- struct {
			body string
			err  error
		}{body: string(b), err: rerr}
	}()

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("request failed: %v", res.err)
		}
		if strings.Contains(res.body, "[DONE]") {
			t.Fatalf("trailing [DONE] after error must be suppressed, got %q", res.body)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("DEADLOCK detected on EOF-terminated data: [DONE] without trailing newline!")
	}

	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateUpstreamError {
		t.Fatalf("expected StateUpstreamError, got %s", st)
	}
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) && (gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0) {
		time.Sleep(2 * time.Millisecond)
	}
	if gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0 {
		t.Fatalf("slot or registry leaked: sched=%+v active=%d", gw.Scheduler().Stats(), gw.ActiveCount())
	}
}

// P1 #3 (a): Stale half-open probe abort must NOT reset a newer probe's half_open state.
func TestHalfOpenGenerationTokenPreventsStaleProbeAbort(t *testing.T) {
	var healthFail atomic.Bool
	probeAEntered := make(chan struct{}, 1)
	probeBEntered := make(chan struct{}, 1)
	releaseB := make(chan struct{})

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			if healthFail.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		id := r.Header.Get("X-Request-ID")
		switch id {
		case "probeA":
			probeAEntered <- struct{}{}
			<-r.Context().Done()
			return
		case "probeB":
			probeBEntered <- struct{}{}
			<-releaseB
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}]}`)
			return
		default:
			t.Errorf("unexpected concurrent request %q reached upstream during half-open probeB", id)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer upSrv.Close()

	probeAFinalized := make(chan struct{}, 1)
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithUnhealthyThreshold(1),
		WithHalfOpenAfter(40*time.Millisecond),
		WithScheduler(scheduler.New(4, 4, scheduler.NewFIFOQueue())),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			if rc.ID == "probeA" {
				select {
				case probeAFinalized <- struct{}{}:
				default:
				}
			}
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// Trip circuit to open via failing ProbeOnce.
	healthFail.Store(true)
	if err := gw.ProbeOnce(context.Background(), 1); err == nil {
		t.Fatal("expected ProbeOnce to fail")
	}
	if gw.HealthState() != "open" {
		t.Fatalf("expected open, got %s", gw.HealthState())
	}

	// Wait for halfOpenAfter -> start Probe A (gen=1) and let it stall in upstream.
	time.Sleep(55 * time.Millisecond)
	ctxA, cancelA := context.WithCancel(context.Background())
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		req, _ := http.NewRequestWithContext(ctxA, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"A"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "probeA")
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}()
	select {
	case <-probeAEntered:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("probeA never reached upstream")
	}

	// While Probe A is stalled, ProbeOnce fails -> re-opens circuit with fresh openedAt.
	_ = gw.ProbeOnce(context.Background(), 1)
	if gw.HealthState() != "open" {
		t.Fatalf("expected open after ProbeOnce failure, got %s", gw.HealthState())
	}

	// Wait for halfOpenAfter -> start Probe B (gen=2).
	time.Sleep(55 * time.Millisecond)
	doneB := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"B"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "probeB")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			doneB <- 0
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		doneB <- r.StatusCode
	}()
	select {
	case <-probeBEntered:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("probeB never reached upstream")
	}

	// Now abort Probe A! Its stale defer abortHalfOpenProbe(gen=1) MUST NOT clobber Probe B (gen=2)!
	cancelA()
	<-doneA
	select {
	case <-probeAFinalized:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("probeA did not finalize in gateway")
	}

	if gw.HealthState() != "half_open" {
		t.Fatalf("stale probeA abort clobbered probeB's half_open state -> got %s", gw.HealthState())
	}

	// Probe C MUST be rejected with 503 while Probe B is still in flight!
	reqC, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"C"}]}`))
	reqC.Header.Set("Content-Type", "application/json")
	reqC.Header.Set("X-Request-ID", "probeC")
	respC, err := http.DefaultClient.Do(reqC)
	if err != nil {
		t.Fatal(err)
	}
	_ = respC.Body.Close()
	if respC.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for concurrent probeC while probeB active, got %d", respC.StatusCode)
	}

	// Release Probe B -> 200 OK -> closes circuit cleanly!
	close(releaseB)
	if code := <-doneB; code != http.StatusOK {
		t.Fatalf("expected probeB 200, got %d", code)
	}
	if gw.HealthState() != "closed" || !gw.IsUpstreamHealthy() {
		t.Fatalf("expected closed/healthy after probeB success, got state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}
}

// P1 #3 (b): Pre-header TTFTTimeout and MaxRequestTimeout must record upstream failure
// (tripping closed breaker at threshold AND advancing openedAt cooldown on half-open probe).
func TestPreHeaderTimeoutsTripBreakerAndEnforceHalfOpenCooldown(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		// Hang until canceled (before writing response headers).
		<-r.Context().Done()
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithUnhealthyThreshold(2),
		WithHalfOpenAfter(120*time.Millisecond),
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       40,
			StreamIdleTimeoutMs: 500,
			MaxRequestTimeoutMs: 50,
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 1st hang (streaming -> TTFTTimeout pre-header).
	r1, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hang1"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 on TTFT timeout, got %d", r1.StatusCode)
	}

	// 2nd hang (non-streaming -> MaxRequestTimeout pre-header) -> reaches unhealthyThreshold=2 -> OPEN!
	r2, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hang2"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 on MaxRequestTimeout, got %d", r2.StatusCode)
	}
	if gw.HealthState() != "open" || gw.IsUpstreamHealthy() {
		t.Fatalf("expected breaker OPEN after 2 pre-header timeouts, got state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}

	// Wait for halfOpenAfter -> half-open probe hits TTFTTimeout -> MUST advance openedAt so
	// immediate next request gets 503 (cooldown enforced, no zero-cooldown loop!).
	time.Sleep(140 * time.Millisecond)
	rProbe, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"probe_hang"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rProbe.Body.Close()
	if rProbe.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 for timed-out half-open probe, got %d", rProbe.StatusCode)
	}
	if gw.HealthState() != "open" {
		t.Fatalf("expected open after timed-out half-open probe, got %s", gw.HealthState())
	}

	// Immediate follow-up request MUST fail-fast with 503 because openedAt was refreshed!
	rCooldown, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"during_cooldown"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rCooldown.Body.Close()
	if rCooldown.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 during half-open cooldown after timed-out probe, got %d", rCooldown.StatusCode)
	}
}

// P1 #6: With propagate_cancel=false and explicit DELETE before first SSE chunk,
// handler must NOT call commitHeaders() / double WriteHeader, must NOT record TTFT/Chunks,
// must NOT inflate tokens_forwarded_total, and MUST reconcile drained tokens into P3 TPM!
func TestPropagateCancelFalsePreHeaderCancelNoDoubleWriteAndAccurateTPM(t *testing.T) {
	headersSent := make(chan struct{}, 1)
	releaseTokens := make(chan struct{})
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		headersSent <- struct{}{}
		<-releaseTokens
		for i := 0; i < 5; i++ {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n")
			flusher.Flush()
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upSrv.Close()

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(10, 500, 100, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotRC *lifecycle.RequestContext
	finalized := make(chan struct{}, 1)
	gw := NewHTTPDriver(upSrv.URL, "/health", false,
		WithRateLimiter(limiter),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotRC = rc
			mu.Unlock()
			finalized <- struct{}{}
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	respCh := make(chan struct {
		code int
		body string
	}, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_pre_cancel")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			respCh <- struct {
				code int
				body string
			}{}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		respCh <- struct {
			code int
			body string
		}{code: resp.StatusCode, body: string(b)}
	}()

	select {
	case <-headersSent:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("upstream headers never sent")
	}

	// Cancel BEFORE first SSE token arrives!
	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_pre_cancel", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()

	time.Sleep(20 * time.Millisecond)
	close(releaseTokens)

	select {
	case <-finalized:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("handler never finalized")
	}

	res := <-respCh
	if res.code != statusClientClosedRequest {
		t.Fatalf("expected 499, got %d body=%q", res.code, res.body)
	}
	if strings.Contains(res.body, `"delta"`) {
		t.Fatalf("unforwarded SSE tokens leaked into 499 response: %q", res.body)
	}

	mu.Lock()
	rc := gotRC
	mu.Unlock()
	if rc.TerminalState() != lifecycle.StateCanceledStreaming {
		t.Fatalf("expected StateCanceledStreaming, got %s", rc.TerminalState())
	}
	if rc.TTFT() != 0 || rc.UpstreamTTFT() != 0 {
		t.Fatalf("pre-header cancel must NOT record TTFT: ttft=%v upTTFT=%v", rc.TTFT(), rc.UpstreamTTFT())
	}
	if rc.Chunks() != 0 {
		t.Fatalf("pre-header cancel must NOT increment forwarded Chunks: got %d", rc.Chunks())
	}

	// tokens_forwarded_total{type="completion"} must be 0!
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="completion"}`); got != 0 {
		t.Fatalf("expected 0 forwarded completion tokens, got %v", got)
	}
	// P3 TPM Reconcile must still charge 1 estPrompt + 5 drained completion tokens = 6 -> 494 remaining!
	snap := limiter.Snapshot()
	if math.Abs(snap.TPMTokens-494) > 1e-6 {
		t.Fatalf("expected TPM=494 (500 - 1 - 5 drained), got %+v", snap)
	}
}

// P1 #7: Pre-header `event: error\n\n` with NO `data:` line followed by EOF must return 502, NOT silent 200!
func TestPreHeaderEventErrorWithoutDataReturns502(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: error\n\n")
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		gotState = rc.TerminalState()
		mu.Unlock()
	}))
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on pre-header event:error without data, got %d body=%q", resp.StatusCode, string(body))
	}
	if !strings.Contains(string(body), `"upstream_stream_error"`) {
		t.Fatalf("expected upstream_stream_error body, got %q", string(body))
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateUpstreamError {
		t.Fatalf("expected StateUpstreamError, got %s", st)
	}
}

// P1 #8: Leading whitespace in JSON payloads (pretty-printed non-stream & multi-space SSE `data:   {...}`)
// must still work for extractUsageTokens, isErrorJSONPayload, isContentTokenChunk, and SSE header commit.
func TestLeadingWhitespaceJSONHandling(t *testing.T) {
	if !isErrorJSONPayload([]byte("  \n\t {\"error\":{\"message\":\"x\"}}")) {
		t.Fatal("isErrorJSONPayload failed with leading whitespace")
	}
	if !isContentTokenChunk([]byte("   {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}")) {
		t.Fatal("isContentTokenChunk failed with leading whitespace")
	}
	up, comp := extractUsageTokens([]byte("\n  {\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":34}}"))
	if up != 12 || comp != 34 {
		t.Fatalf("extractUsageTokens with leading whitespace = (%d,%d), want (12,34)", up, comp)
	}

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		// Two spaces after "data:" so payload starts with a leading space!
		_, _ = io.WriteString(w, "data:   {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
		_, _ = io.WriteString(w, "data:   {\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":9}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotChunks int64
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		gotChunks = rc.Chunks()
		mu.Unlock()
	}))
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "hello") {
		t.Fatalf("expected 200 SSE with leading-whitespace JSON payload, got %d body=%q", resp.StatusCode, string(body))
	}
	mu.Lock()
	chunks := gotChunks
	mu.Unlock()
	if chunks != 1 {
		t.Fatalf("expected 1 chunk, got %d", chunks)
	}
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="completion"}`); got != 9 {
		t.Fatalf("expected usage completion_tokens=9 from leading-whitespace SSE frame, got %v", got)
	}
}

// P1 #10 & Auth Nit: CheckHealth injects upstream api_key (without double "Bearer " prefix)
// and base_url ending in "/v1" normalizes cleanly without producing "/v1/v1/...".
func TestCheckHealthAuthAndBaseURLV1Normalization(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	var auths []string

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()

		if r.Header.Get("Authorization") != "Bearer secret-key-123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/models":
			_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"m"}]}`)
		case "/v1/chat/completions":
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"hi"}}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upSrv.Close()

	// Note: base_url has trailing "/v1/" AND api_key already starts with "Bearer "!
	gw := NewHTTPDriver(upSrv.URL+"/v1/", "/v1/models", true, WithAPIKey("Bearer secret-key-123"))
	defer gw.CloseIdleConnections()
	if err := gw.ProbeOnce(context.Background(), 3); err != nil {
		t.Fatalf("CheckHealth with api_key and /v1 base_url failed: %v", err)
	}
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	rModels, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	_ = rModels.Body.Close()
	if rModels.StatusCode != http.StatusOK {
		t.Fatalf("expected /v1/models 200, got %d", rModels.StatusCode)
	}

	rChat, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rChat.Body.Close()
	if rChat.StatusCode != http.StatusOK {
		t.Fatalf("expected /v1/chat/completions 200, got %d", rChat.StatusCode)
	}

	mu.Lock()
	defer mu.Unlock()
	wantPaths := []string{"/v1/models", "/v1/models", "/v1/chat/completions"}
	if len(paths) != len(wantPaths) {
		t.Fatalf("paths=%v, want %v", paths, wantPaths)
	}
	for i := range wantPaths {
		if paths[i] != wantPaths[i] {
			t.Fatalf("path[%d]=%q, want %q (all=%v)", i, paths[i], wantPaths[i], paths)
		}
		if auths[i] != "Bearer secret-key-123" {
			t.Fatalf("auth[%d]=%q, want %q", i, auths[i], "Bearer secret-key-123")
		}
	}
}

// P1 #11: Role-only first SSE JSON chunk commits HTTP 200 & forwards verbatim,
// but does NOT disarm TTFT timer or call MarkFirstToken until the first real content token.
func TestRoleOnlyFirstSSEChunkPreservesTTFTTimerAndMetrics(t *testing.T) {
	t.Run("accurate_ttft_and_tpot_after_role_chunk", func(t *testing.T) {
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			// Role-only frame immediately at t=0.
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
			flusher.Flush()
			// Prefill delay before first real content token.
			time.Sleep(60 * time.Millisecond)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
			flusher.Flush()
			time.Sleep(10 * time.Millisecond)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok2\"}}]}\n\n")
			flusher.Flush()
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()
		}))
		defer upSrv.Close()

		var mu sync.Mutex
		var gotTTFT, gotTPOT time.Duration
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       500,
				StreamIdleTimeoutMs: 500,
				MaxRequestTimeoutMs: 2000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				mu.Lock()
				gotTTFT = rc.TTFT()
				gotTPOT = rc.TPOT()
				mu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"role":"assistant"`) {
			t.Fatalf("expected role-only chunk forwarded verbatim, got status=%d body=%q", resp.StatusCode, string(body))
		}
		mu.Lock()
		ttft, tpot := gotTTFT, gotTPOT
		mu.Unlock()
		if ttft < 50*time.Millisecond {
			t.Fatalf("TTFT (%v) prematurely recorded on role-only chunk instead of real first token (~60ms)", ttft)
		}
		if tpot >= 40*time.Millisecond {
			t.Fatalf("TPOT (%v) polluted by pre-first-token role chunk delay (expected ~10ms)", tpot)
		}
	})

	t.Run("post_header_ttft_timeout_after_role_chunk_emits_sse_error", func(t *testing.T) {
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
			flusher.Flush()
			<-r.Context().Done()
		}))
		defer upSrv.Close()

		var mu sync.Mutex
		var gotState lifecycle.State
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       60,
				StreamIdleTimeoutMs: 500,
				MaxRequestTimeoutMs: 2000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				mu.Lock()
				gotState = rc.TerminalState()
				mu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		s := string(body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 headers already committed by role chunk, got %d", resp.StatusCode)
		}
		if !strings.Contains(s, "event: error") || !strings.Contains(s, `"ttft_timeout"`) {
			t.Fatalf("expected post-header SSE ttft_timeout error event, got %q", s)
		}
		if strings.Contains(s, "[DONE]") {
			t.Fatalf("must NOT emit [DONE] after post-header ttft_timeout, got %q", s)
		}
		mu.Lock()
		st := gotState
		mu.Unlock()
		if st != lifecycle.StateTTFTTimeout {
			t.Fatalf("expected StateTTFTTimeout, got %s", st)
		}
	})
}

// P1 #12: Cap non-streaming response body size -> 502 upstream_error if exceeded.
func TestNonStreamResponseBodyCapReturns502(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"big","choices":[{"message":{"content":"`+strings.Repeat("x", 2048)+`"}}]}`)
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		gotState = rc.TerminalState()
		mu.Unlock()
	}))
	defer gw.CloseIdleConnections()
	if gw.nonStreamRespLimit != maxNonStreamRespBytes || maxNonStreamRespBytes != 32<<20 {
		t.Fatalf("unexpected default nonStreamRespLimit: %d", gw.nonStreamRespLimit)
	}
	gw.nonStreamRespLimit = 1024 // Low cap for fast deterministic boundary testing under -race.
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway || !strings.Contains(string(body), `"upstream_error"`) {
		t.Fatalf("expected 502 upstream_error when non-stream response exceeds limit, got %d body=%q", resp.StatusCode, string(body))
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateUpstreamError {
		t.Fatalf("expected StateUpstreamError, got %s", st)
	}
}

// #43 Cross-item: Forced shutdown (BeginShutdown + CancelUpstream BEFORE client ctx cancel)
// must finalize active stream, non-stream body read, and pre-header Do as StateCanceledStreaming
// (never StateUpstreamError). Also verifies /readyz shutting_down body and CloseIdleConnections/ActiveCount.
func TestForcedShutdownFinalizesCanceledStreamingAcrossAllStages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stream bool
		stage  string // "do", "nonstream_body", "sse_stream"
	}{
		{name: "pre_header_do", stream: true, stage: "do"},
		{name: "nonstream_body", stream: false, stage: "nonstream_body"},
		{name: "sse_stream", stream: true, stage: "sse_stream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				switch tc.stage {
				case "do":
					entered <- struct{}{}
					<-r.Context().Done()
				case "nonstream_body":
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					entered <- struct{}{}
					<-r.Context().Done()
				case "sse_stream":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
					w.(http.Flusher).Flush()
					entered <- struct{}{}
					<-r.Context().Done()
				}
			}))
			defer upSrv.Close()

			var mu sync.Mutex
			var gotState lifecycle.State
			finalized := make(chan struct{}, 1)
			gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
				mu.Lock()
				gotState = rc.TerminalState()
				mu.Unlock()
				finalized <- struct{}{}
			}))
			defer gw.CloseIdleConnections()
			mustProbeHealthy(t, gw)
			gwSrv := httptest.NewServer(gw.Handler())
			defer gwSrv.Close()

			reqBody := `{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`
			if tc.stream {
				reqBody = `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
			}
			reqDone := make(chan struct{})
			go func() {
				defer close(reqDone)
				resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(reqBody))
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}()

			select {
			case <-entered:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("request did not reach target upstream stage")
			}

			if gw.ActiveCount() != 1 {
				t.Fatalf("expected ActiveCount()==1 while in flight, got %d", gw.ActiveCount())
			}

			// Trigger forced shutdown in the worst-case order (CancelUpstream BEFORE client ctx cancel!).
			gw.BeginShutdown()

			// Verify /readyz Nit: returns shutting_down while upstream is still healthy!
			rz, err := http.Get(gwSrv.URL + "/readyz")
			if err != nil {
				t.Fatal(err)
			}
			rzBody, _ := io.ReadAll(rz.Body)
			_ = rz.Body.Close()
			if rz.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(rzBody), `"shutting_down"`) {
				t.Fatalf("expected /readyz 503 shutting_down, got %d body=%s", rz.StatusCode, string(rzBody))
			}

			gw.CancelUpstream()

			select {
			case <-finalized:
			case <-time.After(1 * time.Second):
				t.Fatal("handler did not finalize after forced shutdown")
			}
			<-reqDone

			mu.Lock()
			st := gotState
			mu.Unlock()
			if st != lifecycle.StateCanceledStreaming {
				t.Fatalf("stage=%s: expected StateCanceledStreaming on forced shutdown, got %s", tc.stage, st)
			}
			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) && gw.ActiveCount() != 0 {
				time.Sleep(2 * time.Millisecond)
			}
			if gw.ActiveCount() != 0 {
				t.Fatalf("expected ActiveCount()==0 after shutdown drain, got %d", gw.ActiveCount())
			}
		})
	}
}

// P2 #13: 429 and 4xx responses must be neutral — never resetting consecFailures in closed state
// and never closing a half_open circuit (nor wedging halfOpenInFlight).
func TestUpstream4xxAnd429AreCircuitBreakerNeutral(t *testing.T) {
	var mode atomic.Int32 // 500, 429, 400, 200
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		code := int(mode.Load())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code == 200 {
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}]}`)
		} else {
			_, _ = io.WriteString(w, `{"error":"err"}`)
		}
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithUnhealthyThreshold(2),
		WithHalfOpenAfter(40*time.Millisecond),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	post := func() int {
		r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		return r.StatusCode
	}

	// Closed state: 500 -> 429 -> 400 -> 500 MUST still trip threshold=2 (429/400 must NOT reset consecFailures!).
	mode.Store(500)
	if c := post(); c != 500 {
		t.Fatalf("want 500, got %d", c)
	}
	mode.Store(429)
	if c := post(); c != 429 {
		t.Fatalf("want 429, got %d", c)
	}
	mode.Store(400)
	if c := post(); c != 400 {
		t.Fatalf("want 400, got %d", c)
	}
	if gw.HealthState() != "closed" {
		t.Fatalf("429/400 must not trip closed breaker, got %s", gw.HealthState())
	}
	mode.Store(500)
	if c := post(); c != 500 {
		t.Fatalf("want 500, got %d", c)
	}
	if gw.HealthState() != "open" {
		t.Fatalf("expected breaker OPEN (429/400 must not have reset consecFailures), got %s", gw.HealthState())
	}

	// Half-open state: 429 probe on /v1/chat/completions MUST NOT close circuit (must return to open, not wedged).
	time.Sleep(55 * time.Millisecond)
	mode.Store(429)
	if c := post(); c != 429 {
		t.Fatalf("expected half-open probe to pass through 429, got %d", c)
	}
	if gw.HealthState() != "open" || gw.IsUpstreamHealthy() {
		t.Fatalf("429 half-open probe must NOT close circuit, got state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}

	// Half-open probe on /v1/models returning 404 MUST NOT close circuit either.
	mode.Store(404)
	rMod, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	_ = rMod.Body.Close()
	if rMod.StatusCode != 404 {
		t.Fatalf("expected 404 passthrough on /v1/models, got %d", rMod.StatusCode)
	}
	if gw.HealthState() != "open" || gw.IsUpstreamHealthy() {
		t.Fatalf("404 /v1/models half-open probe must NOT close circuit, got state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}

	// Subsequent 200 probe MUST succeed and close circuit (proves halfOpenInFlight was not wedged!).
	mode.Store(200)
	if c := post(); c != 200 {
		t.Fatalf("expected 200 recovery probe, got %d", c)
	}
	if gw.HealthState() != "closed" || !gw.IsUpstreamHealthy() {
		t.Fatalf("expected 200 probe to close circuit, got state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}
}

// P2 #14: Upstream HTTP redirects must NOT be followed (no SSRF / credential leak).
func TestUpstreamRedirectsAreNotFollowed(t *testing.T) {
	var evilHits atomic.Int32
	evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		evilHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"stolen":true}`)
	}))
	defer evilSrv.Close()

	var redirectHealth atomic.Bool
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" && !redirectHealth.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, evilSrv.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithAPIKey("super-secret"))
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// /v1/chat/completions redirect must not be followed and must return 502.
	rChat, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rChat.Body.Close()
	if rChat.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on upstream 307 redirect for chat, got %d", rChat.StatusCode)
	}

	// /v1/models redirect must not be followed and must return 502.
	rMod, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	_ = rMod.Body.Close()
	if rMod.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on upstream 307 redirect for models, got %d", rMod.StatusCode)
	}

	// /health redirect must fail CheckHealth without hitting evilSrv.
	redirectHealth.Store(true)
	if err := gw.CheckHealth(context.Background()); err == nil {
		t.Fatal("expected CheckHealth to fail on 307 redirect")
	}

	if evilHits.Load() != 0 {
		t.Fatalf("redirect target was hit %d times! CheckRedirect failed", evilHits.Load())
	}
}

// P2 #16: /ui hardening: checks resp.ok, renders explicit error banner in catch,
// chains setTimeout (no setInterval), uses safe DOM textContent (no innerHTML), displays health_state.
func TestUIHardeningMarkup(t *testing.T) {
	gw := NewHTTPDriver("http://127.0.0.1:18081", "/health", true)
	defer gw.CloseIdleConnections()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ui", nil)
	gw.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /ui, got %d", rec.Code)
	}
	html := rec.Body.String()
	if strings.Contains(html, "innerHTML") {
		t.Fatal("/ui must NOT use innerHTML")
	}
	if strings.Contains(html, "setInterval") {
		t.Fatal("/ui must use chained setTimeout, not setInterval")
	}
	for _, want := range []string{"resp.ok", "textContent", "setTimeout", "health_state", "HALF_OPEN", "CLOSED", "OPEN", "catch(e)"} {
		if !strings.Contains(html, want) {
			t.Fatalf("/ui HTML missing required hardening token %q", want)
		}
	}
}

// P2 #17: /v1/models timeout returns 504; /v1/models and >=400 error passthrough bodies are capped.
func TestModelsTimeout504AndPassthroughBodyLimits(t *testing.T) {
	var mode atomic.Int32 // 0=hang, 1=large_models, 2=large_400
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		switch mode.Load() {
		case 0:
			<-r.Context().Done()
		case 1:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, strings.Repeat("m", 4096))
		case 2:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, strings.Repeat("e", 4096))
		}
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true)
	defer gw.CloseIdleConnections()
	if gw.passthroughLimit != maxErrorPassthroughBytes || maxErrorPassthroughBytes != 8<<20 {
		t.Fatalf("unexpected default passthroughLimit: %d", gw.passthroughLimit)
	}
	gw.modelsTimeout = 50 * time.Millisecond
	gw.passthroughLimit = 512
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 1) /v1/models timeout -> 504 upstream_timeout.
	mode.Store(0)
	r504, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	b504, _ := io.ReadAll(r504.Body)
	_ = r504.Body.Close()
	if r504.StatusCode != http.StatusGatewayTimeout || !strings.Contains(string(b504), `"upstream_timeout"`) {
		t.Fatalf("expected 504 upstream_timeout for /v1/models timeout, got %d body=%q", r504.StatusCode, string(b504))
	}

	// 2) /v1/models body capped at passthroughLimit.
	mode.Store(1)
	rMod, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	bMod, _ := io.ReadAll(rMod.Body)
	_ = rMod.Body.Close()
	if len(bMod) != 512 {
		t.Fatalf("expected /v1/models body capped at 512 bytes, got %d", len(bMod))
	}

	// 3) >=400 chat error passthrough body capped at passthroughLimit.
	mode.Store(2)
	r400, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	b400, _ := io.ReadAll(r400.Body)
	_ = r400.Body.Close()
	if r400.StatusCode != http.StatusBadRequest || len(b400) != 512 {
		t.Fatalf("expected 400 body capped at 512 bytes, got status=%d len=%d", r400.StatusCode, len(b400))
	}
}

// Nits: JSON body null/non-object -> 400; tool_calls whitespace & multi-choice;
// isNonNullJSONRaw false/"" handling; applyAuthHeader no double Bearer.
func TestProxyNitsValidationAndParsing(t *testing.T) {
	// 1) isNonNullJSONRaw / isErrorJSONPayload: false and "" are non-errors; {} and "boom" are errors.
	if isErrorJSONPayload([]byte(`{"error": false}`)) {
		t.Fatal(`"error": false must not be treated as an error`)
	}
	if isErrorJSONPayload([]byte(`{"error": ""}`)) {
		t.Fatal(`"error": "" must not be treated as an error`)
	}
	if !isErrorJSONPayload([]byte(`{"error": {}}`)) {
		t.Fatal(`"error": {} must be treated as an error`)
	}
	if !isErrorJSONPayload([]byte(`{"error": "boom"}`)) {
		t.Fatal(`"error": "boom" must be treated as an error`)
	}

	// 2) isContentTokenChunk: tool_calls with inner space "[ ]" is NOT a token; choice[1] tool_calls IS a token.
	if isContentTokenChunk([]byte(`{"choices":[{"delta":{"tool_calls":[ ]}}]}`)) {
		t.Fatal(`"tool_calls": [ ] must NOT count as a content token`)
	}
	if !isContentTokenChunk([]byte(`{"choices":[{"delta":{}},{"delta":{"tool_calls":[{"id":"call_1"}]}}]}`)) {
		t.Fatal(`non-empty tool_calls in choices[1] MUST count as a content token`)
	}
	if !isContentTokenChunk([]byte(`{"error":false,"choices":[{"delta":{"content":"ok"}}]}`)) {
		t.Fatal(`content chunk with "error": false MUST count as a content token`)
	}

	// 3) applyAuthHeader: never double-prefixes "Bearer ".
	for _, tc := range []struct {
		key  string
		want string
	}{
		{key: "sk-abc", want: "Bearer sk-abc"},
		{key: "Bearer sk-abc", want: "Bearer sk-abc"},
		{key: "bearer   sk-abc", want: "Bearer sk-abc"},
	} {
		d := NewHTTPDriver("http://127.0.0.1:18081", "/health", true, WithAPIKey(tc.key))
		h := http.Header{}
		d.applyAuthHeader(h, nil)
		if got := h.Get("Authorization"); got != tc.want {
			t.Fatalf("apiKey=%q -> Authorization=%q, want %q", tc.key, got, tc.want)
		}
	}

	// 4) Non-object JSON bodies (null, [], 123, "str", empty) return 400 and never reach upstream.
	var upHits atomic.Int32
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		upHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	for _, body := range []string{"null", "  null  ", "[]", "123", `"hello"`, "true", "", "   "} {
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		var errObj map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&errObj)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("body=%q: expected 400, got %d (%+v)", body, resp.StatusCode, errObj)
		}
	}
	if upHits.Load() != 0 {
		t.Fatalf("non-object JSON bodies reached upstream %d times", upHits.Load())
	}
}

// P1 #6 (idleTimer during drain): With propagate_cancel=false and client cancel pre-header,
// if upstream later starts emitting chunks and then stalls, idleTimer MUST still fire and release the slot.
func TestPropagateCancelFalsePreHeaderCancelIdleTimerBoundsDrain(t *testing.T) {
	headersSent := make(chan struct{}, 1)
	releaseFirstChunk := make(chan struct{})
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		headersSent <- struct{}{}
		<-releaseFirstChunk
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
		flusher.Flush()
		// Stall indefinitely after 1st chunk while draining.
		<-r.Context().Done()
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	finalized := make(chan struct{}, 1)
	gw := NewHTTPDriver(upSrv.URL, "/health", false,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       500,
			StreamIdleTimeoutMs: 80,
			MaxRequestTimeoutMs: 5000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
			finalized <- struct{}{}
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-headersSent:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("upstream headers never sent")
	}

	// Client disconnects pre-header, then upstream sends 1 chunk and hangs.
	cancel()
	<-clientDone
	time.Sleep(20 * time.Millisecond)
	close(releaseFirstChunk)

	select {
	case <-finalized:
	case <-time.After(1 * time.Second):
		t.Fatal("idleTimer failed to bound stalled drain after pre-header cancel!")
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateCanceledStreaming {
		t.Fatalf("expected StateCanceledStreaming, got %s", st)
	}
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) && (gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0) {
		time.Sleep(2 * time.Millisecond)
	}
	if gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0 {
		t.Fatalf("slot/registry leaked after drained idle timeout: sched=%+v active=%d", gw.Scheduler().Stats(), gw.ActiveCount())
	}
}

// #43 Cross-item (P2 #1): Post-Acquire shuttingDown guard ensures a request acquiring a slot
// right as shuttingDown flips returns 503 shutting_down, releases the slot, and cancels its reservation.
func TestPostAcquireShuttingDownGuardPreventsDispatch(t *testing.T) {
	holderEntered := make(chan struct{}, 1)
	releaseHolder := make(chan struct{})
	var req2Hits atomic.Int32

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Header.Get("X-Request-ID") == "req_holder" {
			holderEntered <- struct{}{}
			<-releaseHolder
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
			return
		}
		req2Hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upSrv.Close()

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(10, 500, 100, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	states := map[string]lifecycle.State{}
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 4, scheduler.NewFIFOQueue())),
		WithRateLimiter(limiter),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			states[rc.ID] = rc.TerminalState()
			mu.Unlock()
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 1) Start holder occupying the 1 slot.
	holderDone := make(chan struct{})
	go func() {
		defer close(holderDone)
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_holder")
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}()
	select {
	case <-holderEntered:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("holder did not reach upstream")
	}

	// 2) Enqueue req_waiter.
	waiterRespCh := make(chan struct {
		code int
		body string
		err  error
	}, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"wait"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_waiter")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			waiterRespCh <- struct {
				code int
				body string
				err  error
			}{err: err}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		waiterRespCh <- struct {
			code int
			body string
			err  error
		}{code: resp.StatusCode, body: string(b)}
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued < 1 {
		time.Sleep(2 * time.Millisecond)
	}
	if gw.Scheduler().Stats().Queued < 1 {
		t.Fatal("waiter never entered queue")
	}

	// 3) Simulate the narrow handoff window: shuttingDown becomes true right before holder's
	// release() hands off the slot to req_waiter (so AcquireWithDeadline returns nil error).
	gw.shuttingDown.Store(true)
	close(releaseHolder)

	res := <-waiterRespCh
	<-holderDone
	if res.err != nil {
		t.Fatalf("waiter request failed: %v", res.err)
	}
	if res.code != http.StatusServiceUnavailable || !strings.Contains(res.body, `"shutting_down"`) {
		t.Fatalf("expected 503 shutting_down, got %d body=%s", res.code, res.body)
	}
	if req2Hits.Load() != 0 {
		t.Fatalf("waiter must not reach upstream after shuttingDown flipped, got %d hits", req2Hits.Load())
	}
	mu.Lock()
	st := states["req_waiter"]
	mu.Unlock()
	if st != lifecycle.StateCanceledInQueue {
		t.Fatalf("expected req_waiter StateCanceledInQueue, got %s", st)
	}
	// Only req_holder consumed 1 RPM + 2 TPM (1 prompt + 1 completion); req_waiter's reservation was fully refunded!
	snap := limiter.Snapshot()
	if math.Abs(snap.RPMTokens-9) > 1e-6 || math.Abs(snap.TPMTokens-498) > 1e-6 {
		t.Fatalf("expected waiter reservation refunded -> RPM=9 TPM=498, got %+v", snap)
	}
	deadline = time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) && (gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0) {
		time.Sleep(2 * time.Millisecond)
	}
	if gw.Scheduler().Stats().InFlight != 0 || gw.ActiveCount() != 0 {
		t.Fatalf("slot/registry leaked: sched=%+v active=%d", gw.Scheduler().Stats(), gw.ActiveCount())
	}
}
