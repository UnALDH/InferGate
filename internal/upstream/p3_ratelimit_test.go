package upstream

import (
	"bufio"
	"bytes"
	"context"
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
	"github.com/UnALDH/InferGate/internal/ratelimit"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

// Regression test for Task 7: rate limiter Reserve before Acquire rejects excess requests with
// HTTP 429 rate_limited + Retry-After, finalizes StateRejectedRateLimit, and counts 0 prompt tokens.
func TestRateLimitRejectsWith429RetryAfterAndZeroPromptTokens(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":2}}`)
	}))
	defer upSrv.Close()

	// Frozen clock so no refill happens between request 1 and request 2.
	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(1, 1000, 64, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var states []lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithRateLimiter(limiter),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			states = append(states, rc.TerminalState())
			mu.Unlock()
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 1st request succeeds and consumes the 1 RPM token.
	r1, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r1.Body)
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for first request, got %d", r1.StatusCode)
	}

	// 2nd request must be rejected by rate limiter with 429 rate_limited + Retry-After >= 1.
	r2, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"`+strings.Repeat("word ", 100)+`"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(r2.Body)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(b2), `"rate_limited"`) {
		t.Fatalf("expected 429 rate_limited, got status=%d body=%s", r2.StatusCode, string(b2))
	}
	ra, err := strconv.Atoi(r2.Header.Get("Retry-After"))
	if err != nil || ra < 1 {
		t.Fatalf("expected valid integer Retry-After >= 1, got %q", r2.Header.Get("Retry-After"))
	}

	mu.Lock()
	gotStates := append([]lifecycle.State(nil), states...)
	mu.Unlock()
	if len(gotStates) != 2 || gotStates[0] != lifecycle.StateCompleted || gotStates[1] != lifecycle.StateRejectedRateLimit {
		t.Fatalf("unexpected terminal states: %v", gotStates)
	}

	metricsText := scrapeMetrics(t, gwSrv.URL)
	if got := metricFloat(t, metricsText, `infergate_requests_total{terminal_state="rejected_ratelimit"}`); got != 1 {
		t.Fatalf("expected rejected_ratelimit counter=1, got %v", got)
	}
	// Rejected second request (~125 prompt tokens) must NOT inflate prompt tokens counter (only request 1's 1 token).
	if got := metricFloat(t, metricsText, `infergate_tokens_forwarded_total{type="prompt"}`); got != 1 {
		t.Fatalf("expected prompt tokens=1 (rejected_ratelimit must add 0), got %v", got)
	}
}

// Regression test for Task 7: Reconcile refunds over-reserved completion tokens at finalize,
// and Cancel fully refunds RPM+TPM on pre-dispatch queue_full failures.
func TestRateLimitReconcileAndPreDispatchCancelRefund(t *testing.T) {
	releaseHolder := make(chan struct{})
	holderEntered := make(chan struct{}, 1)

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("X-Request-ID") == "req_hold" {
			holderEntered <- struct{}{}
			<-releaseHolder
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		// Emit only 3 content chunks (far less than reserve_completion_cap=100).
		for i := 0; i < 3; i++ {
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

	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithRateLimiter(limiter),
		WithScheduler(scheduler.New(1, 0, scheduler.NewFIFOQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// Start holder occupying the 1 slot (estPrompt=1, maxTokens=0 -> reserves 1+100 = 101 TPM, 1 RPM).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_hold")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-holderEntered:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("holder did not reach upstream")
	}

	// While holder is running, a 2nd request reserves RPM+TPM then fails at Acquire (429 queue_full).
	// Cancel() MUST refund 1 RPM + all reserved TPM back to the bucket!
	rFull, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"shed"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rFull.Body.Close()
	if rFull.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 queue_full, got %d", rFull.StatusCode)
	}

	// While holder is still in flight, RPM should be 9 (10 - 1 for holder; shed request refunded)
	// and TPM should be 399 (500 - 101 for holder; shed request refunded).
	snapMid := limiter.Snapshot()
	if math.Abs(snapMid.RPMTokens-9) > 1e-6 || math.Abs(snapMid.TPMTokens-399) > 1e-6 {
		t.Fatalf("expected shed request Cancel() refund -> RPM=9 TPM=399, got %+v", snapMid)
	}

	// Finish holder (3 actual chunks + 1 estPrompt = 4 actual tokens -> 97 tokens refunded by Reconcile!).
	close(releaseHolder)
	wg.Wait()

	snapAfter := limiter.Snapshot()
	if math.Abs(snapAfter.RPMTokens-9) > 1e-6 || math.Abs(snapAfter.TPMTokens-496) > 1e-6 {
		t.Fatalf("expected Reconcile() to leave RPM=9 TPM=496 (500-1-3), got %+v", snapAfter)
	}
}

// Regression test for #43 P1 #1: oversized request exceeding TPM capacity must return
// HTTP 413 token_limit_exceeded WITHOUT Retry-After (breaking infinite 429 retry loops),
// finalize StateRejectedRateLimit, and leave both buckets untouched.
func TestRateLimitExceedsCapacityReturns413WithoutRetryAfter(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		t.Error("oversized request must not reach upstream")
		w.WriteHeader(http.StatusOK)
	}))
	defer upSrv.Close()

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(10, 100, 32, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithRateLimiter(limiter),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// ~150 prompt tokens + 32 reserve_completion_cap = 182 > 100 tpmCap -> ErrExceedsCapacity.
	oversizedPrompt := `{"model":"m","stream":false,"messages":[{"role":"user","content":"` + strings.Repeat("word ", 120) + `"}]}`
	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(oversizedPrompt))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for ErrExceedsCapacity, got %d body=%s", resp.StatusCode, string(body))
	}
	if !strings.Contains(string(body), `"token_limit_exceeded"`) {
		t.Fatalf("expected token_limit_exceeded code, got %s", string(body))
	}
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		t.Fatalf("413 token_limit_exceeded must NOT include Retry-After header, got %q", ra)
	}

	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateRejectedRateLimit {
		t.Fatalf("expected StateRejectedRateLimit, got %s", st)
	}

	snap := limiter.Snapshot()
	if math.Abs(snap.RPMTokens-10) > 1e-6 || math.Abs(snap.TPMTokens-100) > 1e-6 {
		t.Fatalf("ErrExceedsCapacity must not consume tokens: got %+v", snap)
	}
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`); got != 0 {
		t.Fatalf("expected 0 prompt tokens on 413 token_limit_exceeded, got %v", got)
	}
}

// Regression test for #44 P1 #9: non-streaming propagate_cancel=false client cancel must
// drain bodyCh and extract upstream usage for P3 TPM Reconcile (without inflating forwarded metrics).
func TestNonStreamPropagateCancelFalseExtractsUsageForReconcile(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		started <- struct{}{}
		<-release
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"done"}}],"usage":{"prompt_tokens":10,"completion_tokens":40}}`)
	}))
	defer upSrv.Close()

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(10, 500, 100, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotState lifecycle.State
	finalized := make(chan struct{}, 1)
	gw := NewHTTPDriver(upSrv.URL, "/health", false,
		WithRateLimiter(limiter),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
			finalized <- struct{}{}
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	respCh := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_ns_drain")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			respCh <- resp
		}
	}()

	select {
	case <-started:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("upstream never started")
	}

	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_ns_drain", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()

	// Allow upstream to finish full generation after explicit cancel.
	time.Sleep(20 * time.Millisecond)
	close(release)

	select {
	case <-finalized:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("handler did not finalize")
	}
	r := <-respCh
	_ = r.Body.Close()
	if r.StatusCode != statusClientClosedRequest {
		t.Fatalf("expected 499, got %d", r.StatusCode)
	}

	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateCanceledStreaming {
		t.Fatalf("expected StateCanceledStreaming, got %s", st)
	}

	// TPM must reflect actual upstream consumption: 500 - (10 + 40) = 450 (NOT refunded to 499!).
	snap := limiter.Snapshot()
	if math.Abs(snap.RPMTokens-9) > 1e-6 || math.Abs(snap.TPMTokens-450) > 1e-6 {
		t.Fatalf("expected RPM=9 TPM=450 after non-stream drain reconcile, got %+v", snap)
	}
	// Forwarded completion tokens metric must stay 0 since response was never forwarded to client.
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="completion"}`); got != 0 {
		t.Fatalf("expected 0 forwarded completion tokens after client cancel, got %v", got)
	}
}

// Regression test for #43 Nit: non-streaming 200 OK omitting usage must estimate completion
// tokens from choices[].message.content so P3 TPM Reconcile does not refund 100% to 0.
func TestNonStreamMissingUsageFallsBackToCompletionEstimateForReconcile(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// 160 ASCII bytes -> estimated 40 completion tokens; NO usage field.
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"`+strings.Repeat("abcd", 40)+`"}}]}`)
	}))
	defer upSrv.Close()

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(10, 500, 100, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatal(err)
	}

	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithRateLimiter(limiter))
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	// estPrompt=1 ("hi"), estimated completion=40 -> TPM should be 500 - 41 = 459 (NOT 499!).
	snap := limiter.Snapshot()
	if math.Abs(snap.TPMTokens-459) > 1e-6 {
		t.Fatalf("expected TPM=459 (500 - 1 - 40 estimated completion), got %+v", snap)
	}
}

// Step 2 admission, refund, reconciliation, and disabled-limiter passthrough verification
// for AI coding tool-calling payloads sharing the same plain-text user message.
func TestStep2ToolPayloadRateLimitAdmissionReconcileAndPassthrough(t *testing.T) {
	plainBody := `{"model":"qwen2.5-7b-instruct","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"fix test"}]}`
	mediumToolBody := `{"model":"qwen2.5-7b-instruct","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"fix test"}],"tools":[{"type":"function","function":{"name":"read_file","description":"Read a UTF-8 Go source file by path and optional line range for debugging test failures.","parameters":{"type":"object","properties":{"path":{"type":"string","description":"Repository relative path"},"start_line":{"type":"integer"},"end_line":{"type":"integer"}},"required":["path"]}}}]}`
	heavyToolBody := `{"model":"qwen2.5-7b-instruct","stream":false,"max_tokens":16,"messages":[{"role":"user","content":"fix test"}],"tools":[{"type":"function","function":{"name":"read_file","description":"Read a UTF-8 Go source file by path and line range.","parameters":{"type":"object","properties":{"path":{"type":"string","description":"Repository relative path"},"start_line":{"type":"integer"},"end_line":{"type":"integer"}},"required":["path"]}}},{"type":"function","function":{"name":"grep_search","description":"Search Go files for a regex pattern or symbol definition across internal packages.","parameters":{"type":"object","properties":{"pattern":{"type":"string"},"directory":{"type":"string"},"case_sensitive":{"type":"boolean"}},"required":["pattern"]}}},{"type":"function","function":{"name":"run_go_test","description":"Execute go test with race detector enabled on a specific package and regex filter.","parameters":{"type":"object","properties":{"pkg":{"type":"string"},"run":{"type":"string"},"count":{"type":"integer"},"extra_notes":{"type":"string","description":"` + strings.Repeat("detailed schema field description ", 20) + `"}},"required":["pkg"]}}}]}`

	estPlain := scheduler.EstimatePromptTokens([]byte(plainBody))
	estMedium := scheduler.EstimatePromptTokens([]byte(mediumToolBody))
	estHeavy := scheduler.EstimatePromptTokens([]byte(heavyToolBody))
	if !(estPlain < estMedium && estMedium < estHeavy) {
		t.Fatalf("expected estPlain(%d) < estMedium(%d) < estHeavy(%d)", estPlain, estMedium, estHeavy)
	}

	t.Run("same_budget_plain_passes_heavy_413_transient_429_zero_backend_and_token_delta", func(t *testing.T) {
		var upstreamHits atomic.Int64
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			upstreamHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":15,"completion_tokens":10}}`)
		}))
		defer upSrv.Close()

		// Single shared budget (tpmCap = estMedium + 25):
		// 1. plainBody (estPlain+16 <= tpmCap) passes 200 and reconciles to 25 actual tokens -> remaining TPM = estMedium.
		// 2. heavyToolBody (estHeavy+16 > tpmCap) fails permanently with 413 token_limit_exceeded (no Retry-After).
		// 3. mediumToolBody (estMedium+16 <= tpmCap, but > remaining estMedium) fails transiently with 429 rate_limited (+ Retry-After).
		tpmCap := estMedium + 25
		if estHeavy+16 <= tpmCap {
			t.Fatalf("test setup error: heavy reserve %d must exceed tpmCap %d", estHeavy+16, tpmCap)
		}

		fixedNow := time.Unix(1700000000, 0)
		limiter, err := ratelimit.New(10, tpmCap, 32, ratelimit.WithClock(func() time.Time { return fixedNow }))
		if err != nil {
			t.Fatal(err)
		}

		gw := NewHTTPDriver(upSrv.URL, "/health", true, WithRateLimiter(limiter))
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		// 1. Plain request passes (200) -> 15 prompt + 10 completion reconciled (remaining TPM = estMedium).
		r1, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(plainBody))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r1.Body)
		_ = r1.Body.Close()
		if r1.StatusCode != http.StatusOK {
			t.Fatalf("plain request expected 200, got %d", r1.StatusCode)
		}
		if upstreamHits.Load() != 1 {
			t.Fatalf("expected 1 upstream hit after plain request, got %d", upstreamHits.Load())
		}
		promptAfterPlain := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`)
		if promptAfterPlain != float64(estPlain) {
			t.Fatalf("expected prompt forwarded=%d after plain request, got %v", estPlain, promptAfterPlain)
		}

		// 2. Heavy tool request exceeds TPM capacity -> 413 token_limit_exceeded without Retry-After,
		// 0 upstream hits added, 0 forwarded prompt token delta.
		r2, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(heavyToolBody))
		if err != nil {
			t.Fatal(err)
		}
		b2, _ := io.ReadAll(r2.Body)
		_ = r2.Body.Close()
		if r2.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(string(b2), `"token_limit_exceeded"`) {
			t.Fatalf("heavy tool request expected 413 token_limit_exceeded, got %d body=%s", r2.StatusCode, string(b2))
		}
		if ra := r2.Header.Get("Retry-After"); ra != "" {
			t.Fatalf("413 must NOT set Retry-After, got %q", ra)
		}
		if upstreamHits.Load() != 1 {
			t.Fatalf("413 rejected tool request must not reach upstream: hits=%d", upstreamHits.Load())
		}
		if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`); got != promptAfterPlain {
			t.Fatalf("413 must add 0 prompt tokens: before=%v after=%v", promptAfterPlain, got)
		}

		// 3. Medium tool request fits inside tpmCap (estMedium+16 <= estMedium+25),
		// but exceeds current remaining balance (estMedium) -> transient 429 rate_limited + Retry-After,
		// 0 backend hit delta, and 0 forwarded prompt token delta.
		r3, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(mediumToolBody))
		if err != nil {
			t.Fatal(err)
		}
		b3, _ := io.ReadAll(r3.Body)
		_ = r3.Body.Close()
		if r3.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(b3), `"rate_limited"`) {
			t.Fatalf("transient balance exhaustion expected 429 rate_limited, got %d body=%s", r3.StatusCode, string(b3))
		}
		if ra, err := strconv.Atoi(r3.Header.Get("Retry-After")); err != nil || ra < 1 {
			t.Fatalf("429 rate_limited expected integer Retry-After >= 1, got %q", r3.Header.Get("Retry-After"))
		}
		if upstreamHits.Load() != 1 {
			t.Fatalf("429 rejected tool request must not hit upstream: hits=%d", upstreamHits.Load())
		}
		if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`); got != promptAfterPlain {
			t.Fatalf("429 rejected tool request must add 0 prompt tokens: before=%v after=%v", promptAfterPlain, got)
		}
		if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_requests_total{terminal_state="rejected_ratelimit"}`); got != 2 {
			t.Fatalf("expected rejected_ratelimit=2 (one 413 + one 429), got %v", got)
		}
	})

	t.Run("queued_tool_request_cancel_refunds_full_reservation", func(t *testing.T) {
		holderStarted := make(chan struct{}, 1)
		releaseHolder := make(chan struct{})
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			holderStarted <- struct{}{}
			<-releaseHolder
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"done"}}],"usage":{"prompt_tokens":5,"completion_tokens":5}}`)
		}))
		defer upSrv.Close()

		fixedNow := time.Unix(1700000000, 0)
		limiter, err := ratelimit.New(10, 1000, 32, ratelimit.WithClock(func() time.Time { return fixedNow }))
		if err != nil {
			t.Fatal(err)
		}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithRateLimiter(limiter),
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
		)
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(plainBody))
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()
		select {
		case <-holderStarted:
		case <-time.After(time.Second):
			t.Fatal("holder did not enter upstream")
		}

		// Enqueue mediumToolBody behind holder, then cancel it via DELETE while queued.
		qDone := make(chan int, 1)
		go func() {
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(mediumToolBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", "req_tool_queued_cancel")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				qDone <- -1
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			qDone <- resp.StatusCode
		}()

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued < 1 {
			time.Sleep(2 * time.Millisecond)
		}
		if gw.Scheduler().Stats().Queued != 1 {
			t.Fatalf("expected queued=1, got %+v", gw.Scheduler().Stats())
		}

		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_tool_queued_cancel", nil)
		delResp, err := http.DefaultClient.Do(delReq)
		if err != nil {
			t.Fatal(err)
		}
		delBody, _ := io.ReadAll(delResp.Body)
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK || !strings.Contains(string(delBody), `"previous_state":"queued"`) {
			t.Fatalf("expected 200 previous_state=queued, got %d body=%s", delResp.StatusCode, string(delBody))
		}
		if code := <-qDone; code != statusClientClosedRequest {
			t.Fatalf("expected queued tool request to return 499, got %d", code)
		}

		// Finish holder (actual usage 5+5=10). Queued canceled tool request must have refunded 100% of its RPM & TPM.
		close(releaseHolder)
		wg.Wait()

		snap := limiter.Snapshot()
		if math.Abs(snap.RPMTokens-9) > 1e-6 || math.Abs(snap.TPMTokens-990) > 1e-6 {
			t.Fatalf("expected exact refund for queued canceled tool request -> RPM=9 TPM=990, got %+v", snap)
		}
	})

	t.Run("tool_request_reconcile_with_and_without_upstream_usage", func(t *testing.T) {
		var mode atomic.Int32 // 0 = with usage, 1 = without usage
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if mode.Load() == 0 {
				_, _ = io.WriteString(w, `{"id":"u1","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a.go\"}"}}]}}],"usage":{"prompt_tokens":120,"completion_tokens":25}}`)
				return
			}
			// Omit usage: completion estimate falls back to message content (80 ASCII bytes -> 20 tokens),
			// prompt stays estMedium.
			_, _ = io.WriteString(w, `{"id":"u2","choices":[{"message":{"role":"assistant","content":"`+strings.Repeat("abcd", 20)+`"}}]}`)
		}))
		defer upSrv.Close()

		fixedNow := time.Unix(1700000000, 0)
		limiter, err := ratelimit.New(10, 1000, 64, ratelimit.WithClock(func() time.Time { return fixedNow }))
		if err != nil {
			t.Fatal(err)
		}
		gw := NewHTTPDriver(upSrv.URL, "/health", true, WithRateLimiter(limiter))
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		// 1. With upstream usage: consumes 120 + 25 = 145 TPM.
		r1, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(mediumToolBody))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r1.Body)
		_ = r1.Body.Close()
		if r1.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 with usage, got %d", r1.StatusCode)
		}
		wantAfter1 := float64(1000 - 145)
		if snap := limiter.Snapshot(); math.Abs(snap.TPMTokens-wantAfter1) > 1e-6 || math.Abs(snap.RPMTokens-9) > 1e-6 {
			t.Fatalf("after usage reconcile: want RPM=9 TPM=%v, got %+v", wantAfter1, snap)
		}

		// 2. Without upstream usage: consumes estMedium + 20 estimated completion TPM.
		mode.Store(1)
		r2, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(mediumToolBody))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, r2.Body)
		_ = r2.Body.Close()
		if r2.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 without usage, got %d", r2.StatusCode)
		}
		wantAfter2 := wantAfter1 - float64(estMedium+20)
		if snap := limiter.Snapshot(); math.Abs(snap.TPMTokens-wantAfter2) > 1e-6 || math.Abs(snap.RPMTokens-8) > 1e-6 {
			t.Fatalf("after fallback reconcile: want RPM=8 TPM=%v, got %+v", wantAfter2, snap)
		}
	})

	t.Run("disabled_ratelimit_forwards_heavy_tool_payload_bytes_verbatim", func(t *testing.T) {
		var mu sync.Mutex
		var receivedBody []byte
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			receivedBody = b
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"raw","choices":[{"message":{"role":"assistant","content":"ok"}}]}`)
		}))
		defer upSrv.Close()

		gw := NewHTTPDriver(upSrv.URL, "/health", true) // nil limiter -> disabled
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(heavyToolBody))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 when ratelimit disabled, got %d", resp.StatusCode)
		}
		mu.Lock()
		gotBody := receivedBody
		mu.Unlock()
		if !bytes.Equal(gotBody, []byte(heavyToolBody)) {
			t.Fatalf("gateway must forward heavy tool payload verbatim without mutation")
		}
	})
}

// Step 2 scope-limited tool-calling hardening:
//  1. Non-streaming tool_calls fallback estimation is whitespace/formatting-invariant (json.Compact + UTF-8 runes)
//     and supports non-empty legacy message.function_call (ignoring empty/null function_call).
//  2. Streaming valid legacy delta.function_call disarms TTFT timer and counts as a token chunk,
//     while preserving empty-fragment and role-only semantics; modern streaming delta.tool_calls
//     normal completion, explicit DELETE, and truncated EOF all reconcile & drain cleanly.
//  3. Valid positive upstream usage (> 0) always takes precedence; explicit 0 and missing fields
//     fall back independently per-field so zero-value placeholder usage cannot bypass TPM accounting.
func TestStep2ToolCallingStreamingLegacyAndUsagePolicy(t *testing.T) {
	t.Run("non_stream_tool_calls_formatting_invariant_and_legacy_function_call", func(t *testing.T) {
		// Independent analytical expectations (ASCII bytes / 4):
		// Compact tool_calls array is 101 ASCII bytes -> 101/4 = 25 tokens.
		// Compact legacy function_call object is 54 ASCII bytes -> 54/4 = 13 tokens.
		const (
			compactToolArray  = `[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a.go\"}"}}]`
			wantCompactTool   = int64(25)
			compactLegacyObj  = `{"name":"read_file","arguments":"{\"path\":\"a.go\"}"}`
			wantCompactLegacy = int64(13)
		)
		if len(compactToolArray) != 101 || len(compactLegacyObj) != 54 {
			t.Fatalf("sample length sanity failed: tool=%d legacy=%d", len(compactToolArray), len(compactLegacyObj))
		}
		compactToolCalls := `{"id":"c1","choices":[{"message":{"role":"assistant","content":null,"tool_calls":` + compactToolArray + `}}]}`
		prettyToolCalls := `{
			"id": "c1",
			"choices": [
				{
					"message": {
						"role": "assistant",
						"content": null,
						"tool_calls": [
							{
								"id": "call_1",
								"type": "function",
								"function": {
									"name": "read_file",
									"arguments": "{\"path\":\"a.go\"}"
								}
							}
						]
					}
				}
			]
		}`
		estCompact := estimateNonStreamCompletionTokens([]byte(compactToolCalls))
		estPretty := estimateNonStreamCompletionTokens([]byte(prettyToolCalls))
		if estCompact != wantCompactTool || estPretty != wantCompactTool {
			t.Fatalf("non-stream tool_calls estimate mismatch: compact=%d pretty=%d want=%d", estCompact, estPretty, wantCompactTool)
		}

		compactLegacyFC := `{"id":"f1","choices":[{"message":{"role":"assistant","content":null,"function_call":` + compactLegacyObj + `}}]}`
		prettyLegacyFC := `{
			"id": "f1",
			"choices": [{
				"message": {
					"role": "assistant",
					"content": null,
					"function_call": {
						"name": "read_file",
						"arguments": "{\"path\":\"a.go\"}"
					}
				}
			}]
		}`
		estFCCompact := estimateNonStreamCompletionTokens([]byte(compactLegacyFC))
		estFCPretty := estimateNonStreamCompletionTokens([]byte(prettyLegacyFC))
		if estFCCompact != wantCompactLegacy || estFCPretty != wantCompactLegacy {
			t.Fatalf("legacy function_call estimate mismatch: compact=%d pretty=%d want=%d", estFCCompact, estFCPretty, wantCompactLegacy)
		}

		// Empty/null legacy function_call and empty tool_calls must remain 0.
		for _, emptyResp := range []string{
			`{"id":"e1","choices":[{"message":{"role":"assistant","content":"","function_call":null}}]}`,
			`{"id":"e2","choices":[{"message":{"role":"assistant","content":"","function_call":{}}}]}`,
			`{"id":"e3","choices":[{"message":{"role":"assistant","content":"","function_call":{"name":"","arguments":""}}}]}`,
			`{"id":"e4","choices":[{"message":{"role":"assistant","content":"","tool_calls":[]}}]}`,
		} {
			if got := estimateNonStreamCompletionTokens([]byte(emptyResp)); got != 0 {
				t.Fatalf("expected 0 estimate for empty payload %s, got %d", emptyResp, got)
			}
		}
	})

	t.Run("streaming_legacy_function_call_disarms_ttft_and_preserves_empty_and_role", func(t *testing.T) {
		// Unit verification of isContentTokenChunk boundaries.
		if !isContentTokenChunk([]byte(`{"choices":[{"delta":{"function_call":{"name":"get_weather"}}}]}`)) {
			t.Fatal("non-empty delta.function_call.name must count as content token chunk")
		}
		if !isContentTokenChunk([]byte(`{"choices":[{"delta":{"function_call":{"arguments":"{\"city\":\"BJ\"}"}}}]}`)) {
			t.Fatal("non-empty delta.function_call.arguments must count as content token chunk")
		}
		for _, nonToken := range []string{
			`{"choices":[{"delta":{"role":"assistant","content":""}}]}`,
			`{"choices":[{"delta":{"role":"assistant","function_call":null}}]}`,
			`{"choices":[{"delta":{"function_call":{}}}]}`,
			`{"choices":[{"delta":{"function_call":{"name":"","arguments":""}}}]}`,
			`{"choices":[{"delta":{"role":"assistant","content":"","function_call":{"name":"","arguments":""}}}]}`,
			`{"choices":[{"delta":{},"finish_reason":"function_call"}]}`,
			`{"choices":[{"delta":{"tool_calls":[]}}]}`,
		} {
			if isContentTokenChunk([]byte(nonToken)) {
				t.Fatalf("empty/role-only chunk must NOT count as content token chunk: %s", nonToken)
			}
		}

		// Live streaming HTTP test 1: role-only + empty function_call do NOT disarm TTFT,
		// then valid delta.function_call disarms TTFT so subsequent slow arg chunk past TTFTTimeoutMs succeeds.
		var mode atomic.Int32 // 0=valid legacy function_call, 1=empty function_call stall -> ttft_timeout, 2=reuse
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			switch mode.Load() {
			case 0:
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
				flusher.Flush()
				time.Sleep(15 * time.Millisecond)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"function_call\":{\"name\":\"\",\"arguments\":\"\"}}}]}\n\n")
				flusher.Flush()
				time.Sleep(25 * time.Millisecond)
				// Real first token at ~40ms -> disarms 80ms TTFT timer!
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"function_call\":{\"name\":\"read_file\",\"arguments\":\"\"}}}]}\n\n")
				flusher.Flush()
				// Sleep 65ms (total ~105ms > TTFTTimeoutMs=80ms, < StreamIdleTimeoutMs=300ms).
				time.Sleep(65 * time.Millisecond)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"function_call\":{\"arguments\":\"{\\\"path\\\":\\\"a.go\\\"}\"}}}]} \n\n")
				flusher.Flush()
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			case 1:
				// Only role + empty function_call, then stall -> MUST still hit TTFTTimeout!
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
				flusher.Flush()
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"function_call\":{\"name\":\"\",\"arguments\":\"\"}}}]}\n\n")
				flusher.Flush()
				<-r.Context().Done()
			default:
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
				flusher.Flush()
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finStates := map[string]lifecycle.State{}
		finChunks := map[string]int64{}
		finTTFT := map[string]time.Duration{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       80,
				StreamIdleTimeoutMs: 300,
				MaxRequestTimeoutMs: 2000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finStates[rc.ID] = rc.TerminalState()
				finChunks[rc.ID] = rc.Chunks()
				finTTFT[rc.ID] = rc.TTFT()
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

		// 1) Valid legacy function_call stream completes without false ttft_timeout.
		req1, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"call"}]}`))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set("X-Request-ID", "req_legacy_fc_ok")
		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatal(err)
		}
		b1, _ := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		waitWG(t, &handlerWG, 2*time.Second, "legacy fc ok")
		tracker.assertChatDrained(t, "legacy fc ok", 1)

		if resp1.StatusCode != http.StatusOK || strings.Contains(string(b1), "ttft_timeout") || !strings.Contains(string(b1), "data: [DONE]") {
			t.Fatalf("valid legacy function_call expected 200 [DONE] without ttft_timeout, got status=%d body=%q", resp1.StatusCode, string(b1))
		}
		finMu.Lock()
		st1, ch1, ttft1 := finStates["req_legacy_fc_ok"], finChunks["req_legacy_fc_ok"], finTTFT["req_legacy_fc_ok"]
		finMu.Unlock()
		if st1 != lifecycle.StateCompleted || ch1 != 2 || ttft1 < 30*time.Millisecond {
			t.Fatalf("legacy fc ok expected completed chunks=2 ttft>=30ms, got state=%s chunks=%d ttft=%v", st1, ch1, ttft1)
		}

		// 2) Role-only + empty function_call stall MUST still trigger ttft_timeout!
		mode.Store(1)
		req2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"stall"}]}`))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Request-ID", "req_legacy_fc_empty_ttft")
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		b2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		waitWG(t, &handlerWG, 2*time.Second, "legacy fc empty stall")
		tracker.assertChatDrained(t, "legacy fc empty stall", 2)

		if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "ttft_timeout") {
			t.Fatalf("empty function_call stall expected post-header SSE ttft_timeout, got status=%d body=%q", resp2.StatusCode, string(b2))
		}
		finMu.Lock()
		st2 := finStates["req_legacy_fc_empty_ttft"]
		finMu.Unlock()
		if st2 != lifecycle.StateTTFTTimeout {
			t.Fatalf("empty function_call stall expected StateTTFTTimeout, got %s", st2)
		}

		// 3) Slot reuse after TTFT timeout.
		mode.Store(2)
		mustProbeHealthy(t, gw)
		req3, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
		req3.Header.Set("Content-Type", "application/json")
		req3.Header.Set("X-Request-ID", "req_legacy_fc_reuse")
		resp3, err := http.DefaultClient.Do(req3)
		if err != nil {
			t.Fatal(err)
		}
		b3, _ := io.ReadAll(resp3.Body)
		_ = resp3.Body.Close()
		waitWG(t, &handlerWG, 2*time.Second, "legacy fc reuse")
		tracker.assertChatDrained(t, "legacy fc reuse", 3)
		if resp3.StatusCode != http.StatusOK || !strings.Contains(string(b3), "data: [DONE]") {
			t.Fatalf("reuse expected 200 [DONE], got %d body=%q", resp3.StatusCode, string(b3))
		}
	})

	t.Run("streaming_modern_tool_calls_complete_cancel_truncated_eof_and_usage_policy", func(t *testing.T) {
		var mode atomic.Int32
		// 0: stream tool_calls with valid positive usage
		// 1: stream tool_calls with explicit 0 usage (falls back per-field)
		// 2: stream tool_calls mid-stream explicit DELETE
		// 3: stream tool_calls truncated EOF without [DONE]
		// 4: non-stream tool_calls with valid positive usage
		// 5: non-stream tool_calls with explicit 0 completion_tokens + valid prompt_tokens
		// 6: non-stream tool_calls with missing usage (pretty-printed)
		// 7: non-stream genuinely empty output with explicit 0 usage
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			flusher := w.(http.Flusher)
			switch mode.Load() {
			case 0:
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"a.go\\\"}\"}}]}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":33,\"completion_tokens\":17}}\n\n")
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			case 1:
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{}\"}}]}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":0}}\n\n")
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			case 2:
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_del\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n")
				flusher.Flush()
				<-r.Context().Done()
			case 3:
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_eof\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"{}\"}}]}}]}\n\n")
				flusher.Flush()
				// Truncated EOF without data: [DONE]!
			case 4:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"ns_u","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a.go\"}"}}]}}],"usage":{"prompt_tokens":41,"completion_tokens":19}}`)
			case 5:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"ns_z","choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"a.go\"}"}}]}}],"usage":{"prompt_tokens":41,"completion_tokens":0}}`)
			case 6:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, "{\n  \"id\": \"ns_m\",\n  \"choices\": [{\n    \"message\": {\n      \"role\": \"assistant\",\n      \"content\": null,\n      \"tool_calls\": [\n        {\n          \"id\": \"call_1\",\n          \"type\": \"function\",\n          \"function\": {\n            \"name\": \"read_file\",\n            \"arguments\": \"{\\\"path\\\":\\\"a.go\\\"}\"\n          }\n        }\n      ]\n    }\n  }]\n}")
			case 7:
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"ns_e","choices":[{"message":{"role":"assistant","content":""}}],"usage":{"prompt_tokens":12,"completion_tokens":0}}`)
			}
		}))
		defer upSrv.Close()

		fixedNow := time.Unix(1700000000, 0)
		limiter, err := ratelimit.New(100, 2000, 200, ratelimit.WithClock(func() time.Time { return fixedNow }))
		if err != nil {
			t.Fatal(err)
		}

		var finMu sync.Mutex
		finStates := map[string]lifecycle.State{}
		finCounts := map[string]int{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithRateLimiter(limiter),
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

		streamReqBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"tool stream"}]}`
		nonStreamReqBody := `{"model":"mock","stream":false,"messages":[{"role":"user","content":"tool nonstream"}]}`
		// Independent analytical expectations (avoid calling the estimator under test):
		// - "tool stream" (11 ASCII bytes) -> 11/4 = 2 prompt tokens
		// - "tool nonstream" (14 ASCII bytes) -> 14/4 = 3 prompt tokens
		// - compact tool_calls JSON array (101 ASCII bytes) -> 101/4 = 25 completion tokens
		const (
			estStreamPrompt    = 2
			estNonStreamPrompt = 3
			wantToolCompEst    = 25
		)

		wantTPM := 2000.0
		assertTPM := func(label string, delta int) {
			t.Helper()
			wantTPM -= float64(delta)
			snap := limiter.Snapshot()
			if math.Abs(snap.TPMTokens-wantTPM) > 1e-6 {
				t.Fatalf("%s: TPM=%.6f, want %.6f (delta=%d)", label, snap.TPMTokens, wantTPM, delta)
			}
		}

		doPost := func(m int32, id, body string) (*http.Response, string) {
			t.Helper()
			mode.Store(m)
			req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", id)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("%s POST failed: %v", id, err)
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rerr != nil {
				t.Fatalf("%s read failed: %v", id, rerr)
			}
			waitWG(t, &handlerWG, 2*time.Second, id)
			return resp, string(b)
		}

		// Mode 0: streaming tool_calls with valid positive usage -> usage (33 + 17 = 50) takes precedence.
		r0, b0 := doPost(0, "tc_s_usage", streamReqBody)
		if r0.StatusCode != http.StatusOK || !strings.Contains(b0, "data: [DONE]") {
			t.Fatalf("mode 0 failed: %d %q", r0.StatusCode, b0)
		}
		assertTPM("stream valid usage", 33+17)

		// Mode 1: streaming tool_calls with explicit 0 usage -> falls back to estStreamPrompt + 2 chunks.
		r1, b1 := doPost(1, "tc_s_zero", streamReqBody)
		if r1.StatusCode != http.StatusOK || !strings.Contains(b1, "data: [DONE]") {
			t.Fatalf("mode 1 failed: %d %q", r1.StatusCode, b1)
		}
		assertTPM("stream explicit 0 usage fallback", estStreamPrompt+2)

		// Mode 2: streaming tool_calls explicit DELETE -> 1 chunk reconciled + estStreamPrompt, StateCanceledStreaming.
		mode.Store(2)
		req2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(streamReqBody))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Request-ID", "tc_s_del")
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		br2 := bufio.NewReader(resp2.Body)
		_ = readSSEUntil(t, br2, `"call_del"`, true, 2*time.Second)
		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/tc_s_del", nil)
		delResp, err := http.DefaultClient.Do(delReq)
		if err != nil {
			t.Fatal(err)
		}
		_ = delResp.Body.Close()
		rest2, _ := io.ReadAll(br2)
		_ = resp2.Body.Close()
		waitWG(t, &handlerWG, 2*time.Second, "tc_s_del")
		if delResp.StatusCode != http.StatusOK || !strings.Contains(string(rest2), "request_cancelled") {
			t.Fatalf("mode 2 DELETE failed: status=%d rest=%q", delResp.StatusCode, string(rest2))
		}
		assertTPM("stream tool_calls cancel", estStreamPrompt+1)

		// Mode 3: streaming tool_calls truncated EOF without [DONE] -> single SSE error, StateUpstreamError.
		r3, b3 := doPost(3, "tc_s_eof", streamReqBody)
		sum3 := inspectSSEBlocks(b3)
		if r3.StatusCode != http.StatusOK || sum3.totalErrorBlocks != 1 || sum3.doneBlocks != 0 {
			t.Fatalf("mode 3 truncated EOF failed: status=%d sum=%+v body=%q", r3.StatusCode, sum3, b3)
		}
		assertTPM("stream tool_calls truncated EOF", estStreamPrompt+1)

		// Mode 4: non-stream tool_calls with valid positive usage -> usage (41 + 19 = 60) takes precedence.
		r4, _ := doPost(4, "tc_ns_usage", nonStreamReqBody)
		if r4.StatusCode != http.StatusOK {
			t.Fatalf("mode 4 failed: %d", r4.StatusCode)
		}
		assertTPM("non-stream valid usage", 41+19)

		// Mode 5: non-stream tool_calls with valid prompt_tokens=41 and explicit completion_tokens=0 ->
		// prompt uses 41, completion falls back to compact tool_calls estimate (cannot refund to 0!).
		r5, _ := doPost(5, "tc_ns_zero_comp", nonStreamReqBody)
		if r5.StatusCode != http.StatusOK {
			t.Fatalf("mode 5 failed: %d", r5.StatusCode)
		}
		assertTPM("non-stream explicit 0 completion fallback", 41+wantToolCompEst)

		// Mode 6: non-stream pretty-printed tool_calls with missing usage -> estNonStreamPrompt + compact est.
		r6, _ := doPost(6, "tc_ns_missing_pretty", nonStreamReqBody)
		if r6.StatusCode != http.StatusOK {
			t.Fatalf("mode 6 failed: %d", r6.StatusCode)
		}
		assertTPM("non-stream missing usage pretty compact", estNonStreamPrompt+wantToolCompEst)

		// Mode 7: non-stream genuinely empty output with prompt_tokens=12, completion_tokens=0 -> 12 + 0 = 12.
		r7, _ := doPost(7, "tc_ns_empty_zero", nonStreamReqBody)
		if r7.StatusCode != http.StatusOK {
			t.Fatalf("mode 7 failed: %d", r7.StatusCode)
		}
		assertTPM("non-stream empty output explicit 0", 12)

		// Direct Body & state uniqueness check across all 8 dispatched requests.
		tracker.assertChatDrained(t, "tool calling suite", 8)
		wantStates := map[string]lifecycle.State{
			"tc_s_usage":           lifecycle.StateCompleted,
			"tc_s_zero":            lifecycle.StateCompleted,
			"tc_s_del":             lifecycle.StateCanceledStreaming,
			"tc_s_eof":             lifecycle.StateUpstreamError,
			"tc_ns_usage":          lifecycle.StateCompleted,
			"tc_ns_zero_comp":      lifecycle.StateCompleted,
			"tc_ns_missing_pretty": lifecycle.StateCompleted,
			"tc_ns_empty_zero":     lifecycle.StateCompleted,
		}
		finMu.Lock()
		for id, wantSt := range wantStates {
			if finCounts[id] != 1 || finStates[id] != wantSt {
				t.Fatalf("ID %q: count=%d state=%s, want count=1 state=%s", id, finCounts[id], finStates[id], wantSt)
			}
		}
		finMu.Unlock()
	})
}
