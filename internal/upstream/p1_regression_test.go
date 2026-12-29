package upstream

import (
	"io"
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
	"github.com/UnALDH/InferGate/internal/scheduler"
)

func scrapeMetrics(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return string(b)
}

func metricFloat(t *testing.T, metricsText, linePrefix string) float64 {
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
	t.Fatalf("metric line %q not found in:\n%s", linePrefix, metricsText)
	return 0
}

// Regression test for Task 2: rejected/unforwarded requests (503 unhealthy, 429 queue_full,
// 504 queue_timeout, 499 canceled_in_queue) must NOT add to infergate_tokens_forwarded_total{type="prompt"}.
func TestPromptTokensOnlyCountedWhenDispatchedUpstream(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          120 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   2,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 1, scheduler.NewFIFOQueue())),
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      40,
			TTFTTimeoutMs:       1000,
			StreamIdleTimeoutMs: 1000,
			MaxRequestTimeoutMs: 5000,
		}),
	)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	longPrompt := `{"model":"mock","stream":false,"messages":[{"role":"user","content":"` + strings.Repeat("token ", 100) + `"}]}`

	// 1) Unhealthy -> 503 upstream_unavailable (must add 0 prompt tokens).
	r503, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(longPrompt))
	if err != nil {
		t.Fatal(err)
	}
	_ = r503.Body.Close()
	if r503.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", r503.StatusCode)
	}
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`); got != 0 {
		t.Fatalf("503 upstream_unavailable inflated prompt tokens: got %v, want 0", got)
	}

	// Bring healthy, occupy slot with a tiny prompt ("a"), then trigger queue_timeout + queue_full + canceled_in_queue.
	mustProbeHealthy(t, gw)

	var holderWG sync.WaitGroup
	holderWG.Add(1)
	go func() {
		defer holderWG.Done()
		r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}()
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	// Fill the single queue slot (will time out at 40ms -> 504 queue_timeout).
	timeoutDone := make(chan int, 1)
	go func() {
		r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(longPrompt))
		if err != nil {
			timeoutDone <- 0
			return
		}
		_ = r.Body.Close()
		timeoutDone <- r.StatusCode
	}()
	deadline = time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	// Overflow the queue -> 429 queue_full.
	r429, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(longPrompt))
	if err != nil {
		t.Fatal(err)
	}
	_ = r429.Body.Close()
	if r429.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 queue_full, got %d", r429.StatusCode)
	}

	if code := <-timeoutDone; code != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 queue_timeout, got %d", code)
	}
	holderWG.Wait()

	// Only the single tiny holder ("hi", estPrompt=1) was dispatched; the 2 longPrompt rejects (~150 tok each) must contribute 0!
	gotPrompt := metricFloat(t, scrapeMetrics(t, gwSrv.URL), `infergate_tokens_forwarded_total{type="prompt"}`)
	if gotPrompt != 1 {
		t.Fatalf("expected prompt tokens == 1 (holder only), got %v", gotPrompt)
	}
}

// Regression test for Task 2: stream_idle_timeout must NOT pollute infergate_tpot_seconds,
// and rc.TPOT() must reflect LastTokenAt - FirstTokenAt, not FinishedAt.
func TestStreamIdleTimeoutDoesNotPolluteTPOTMetric(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < 4; i++ {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n")
			flusher.Flush()
			time.Sleep(5 * time.Millisecond)
		}
		if r.URL.Query().Get("stall") == "1" || strings.Contains(r.Header.Get("X-Request-ID"), "stall") {
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var stallTPOT time.Duration
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       1000,
			StreamIdleTimeoutMs: 120,
			MaxRequestTimeoutMs: 5000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			if rc.ID == "req_stall" {
				mu.Lock()
				stallTPOT = rc.TPOT()
				mu.Unlock()
			}
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	req1, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"stall"}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Request-ID", "req_stall")
	r1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r1.Body)
	_ = r1.Body.Close()

	if count := metricFloat(t, scrapeMetrics(t, gwSrv.URL), "infergate_tpot_seconds_count"); count != 0 {
		t.Fatalf("stream_idle_timeout must NOT observe infergate_tpot_seconds, got count=%v", count)
	}
	mu.Lock()
	st := stallTPOT
	mu.Unlock()
	// 4 chunks spaced ~5ms apart -> TPOT ~5ms; if polluted by 120ms idle timeout it would be >= 40ms.
	if st <= 0 || st >= 35*time.Millisecond {
		t.Fatalf("expected rc.TPOT() to use LastTokenAt (~5-15ms), got %v", st)
	}

	// Completed stream MUST observe infergate_tpot_seconds.
	req2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"ok"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Request-ID", "req_ok")
	r2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r2.Body)
	_ = r2.Body.Close()

	if count := metricFloat(t, scrapeMetrics(t, gwSrv.URL), "infergate_tpot_seconds_count"); count != 1 {
		t.Fatalf("completed stream must observe infergate_tpot_seconds once, got count=%v", count)
	}
}

// Regression test for Task 2: isContentTokenChunk must treat `"error": null` as no error.
func TestIsContentTokenChunkAllowsExplicitNullError(t *testing.T) {
	nullErrChunk := []byte(`{"id":"1","error":null,"choices":[{"delta":{"content":"hello"}}]}`)
	if isErrorJSONPayload(nullErrChunk) {
		t.Fatal(`isErrorJSONPayload must return false for "error": null`)
	}
	if !isContentTokenChunk(nullErrChunk) {
		t.Fatal(`isContentTokenChunk must return true for content chunk with "error": null`)
	}

	realErrChunk := []byte(`{"id":"1","error":{"message":"boom"},"choices":[{"delta":{"content":"hello"}}]}`)
	if !isErrorJSONPayload(realErrChunk) {
		t.Fatal(`isErrorJSONPayload must return true for non-null "error"`)
	}
	if isContentTokenChunk(realErrChunk) {
		t.Fatal(`isContentTokenChunk must return false for non-null "error"`)
	}
}

// Regression test for Task 4: cloned http.Transport hygiene, DisableCompression, /v1/models gate,
// Authorization injection/passthrough, X-Mock-* gating, and X-Priority trust gating.
func TestTransportAndProxyHygiene(t *testing.T) {
	var mu sync.Mutex
	var gotAuth, gotAcceptEnc, gotMockHdr string

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotAcceptEnc = r.Header.Get("Accept-Encoding")
		gotMockHdr = r.Header.Get("X-Mock-Fail-After-Tokens")
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/models" {
			_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"qwen"}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"hi"}}],"usage":{"completion_tokens":1}}`)
	}))
	defer upSrv.Close()

	// Case 1: default hygiene (no apiKey -> pass through client Auth; forwardMockHeaders=false -> strip X-Mock-*).
	gw := NewHTTPDriver(upSrv.URL, "/health", true)
	tr, ok := gw.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", gw.client.Transport)
	}
	if !tr.DisableCompression || tr.TLSHandshakeTimeout != 10*time.Second || tr.DialContext == nil {
		t.Fatalf("transport hardening missing: DisableCompression=%v TLSHandshakeTimeout=%v DialContext=%v",
			tr.DisableCompression, tr.TLSHandshakeTimeout, tr.DialContext != nil)
	}

	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// /v1/models returns 503 while unhealthy!
	m503, err := http.Get(gwSrv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	_ = m503.Body.Close()
	if m503.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected /v1/models to return 503 when unhealthy, got %d", m503.StatusCode)
	}

	mustProbeHealthy(t, gw)

	// /v1/models passes through client Authorization.
	mReq, _ := http.NewRequest(http.MethodGet, gwSrv.URL+"/v1/models", nil)
	mReq.Header.Set("Authorization", "Bearer client-tok")
	mResp, err := http.DefaultClient.Do(mReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("expected /v1/models 200 when healthy, got %d", mResp.StatusCode)
	}
	mu.Lock()
	if gotAuth != "Bearer client-tok" || gotAcceptEnc != "" {
		t.Fatalf("models hygiene mismatch: auth=%q accept-encoding=%q", gotAuth, gotAcceptEnc)
	}
	mu.Unlock()

	// /v1/chat/completions passes through client Authorization, strips X-Mock-*, and does not send gzip.
	cReq, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"qwen","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	cReq.Header.Set("Content-Type", "application/json")
	cReq.Header.Set("Authorization", "Bearer user-key")
	cReq.Header.Set("X-Mock-Fail-After-Tokens", "2")
	cResp, err := http.DefaultClient.Do(cReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = cResp.Body.Close()
	mu.Lock()
	if gotAuth != "Bearer user-key" || gotMockHdr != "" || gotAcceptEnc != "" {
		t.Fatalf("chat default hygiene mismatch: auth=%q mock=%q accept-enc=%q", gotAuth, gotMockHdr, gotAcceptEnc)
	}
	mu.Unlock()

	// Case 2: configured apiKey overrides client Authorization and forwardMockHeaders=true forwards X-Mock-*.
	gw2 := NewHTTPDriver(upSrv.URL, "/health", true,
		WithAPIKey("server-secret"),
		WithForwardMockHeaders(true),
	)
	mustProbeHealthy(t, gw2)
	gw2Srv := httptest.NewServer(gw2.Handler())
	defer gw2Srv.Close()

	cReq2, _ := http.NewRequest(http.MethodPost, gw2Srv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"qwen","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	cReq2.Header.Set("Content-Type", "application/json")
	cReq2.Header.Set("Authorization", "Bearer ignored-client-key")
	cReq2.Header.Set("X-Mock-Fail-After-Tokens", "2")
	cResp2, err := http.DefaultClient.Do(cReq2)
	if err != nil {
		t.Fatal(err)
	}
	_ = cResp2.Body.Close()
	mu.Lock()
	if gotAuth != "Bearer server-secret" || gotMockHdr != "2" {
		t.Fatalf("configured hygiene mismatch: auth=%q mock=%q", gotAuth, gotMockHdr)
	}
	mu.Unlock()
}

// Regression test for Task 4: X-Priority must be ignored unless trustPriorityHeader=true.
func TestXPriorityIgnoredUnlessTrusted(t *testing.T) {
	releaseHolder := make(chan struct{})
	var mu sync.Mutex
	var order []string

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		id := r.Header.Get("X-Request-ID")
		if id == "holder" {
			<-releaseHolder
		} else {
			mu.Lock()
			order = append(order, id)
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upSrv.Close()

	// trustPriorityHeader defaults to false: heavy request with X-Priority: 5 (+3500ms - 2500ms = +1000ms)
	// MUST NOT beat a normal/fast request, and normal request with X-Priority: 5 (+1500ms - 2500ms = -1000ms)
	// MUST NOT preempt a fast request (+0ms)!
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithPolicy("virtual_deadline"),
		WithScheduler(scheduler.New(1, 4, scheduler.NewVirtualDeadlineQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	send := func(id, body, prio string) {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", id)
		if prio != "" {
			req.Header.Set("X-Priority", prio)
		}
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}

	wg.Add(1)
	go send("holder", `{"model":"m","stream":false,"messages":[{"role":"user","content":"hold"}]}`, "")
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	// Enqueue a normal-tier (~400 tok) request forging X-Priority: 5 first, then a fast-tier request.
	normalBody := `{"model":"m","stream":false,"messages":[{"role":"user","content":"` + strings.Repeat("abcd ", 320) + `"}]}`
	fastBody := `{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`

	wg.Add(1)
	go send("forged_normal", normalBody, "5")
	deadline = time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued < 1 {
		time.Sleep(2 * time.Millisecond)
	}

	wg.Add(1)
	go send("legit_fast", fastBody, "")
	deadline = time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued < 2 {
		time.Sleep(2 * time.Millisecond)
	}

	close(releaseHolder)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "legit_fast" {
		t.Fatalf("untrusted X-Priority defeated fast tier! dispatch order=%v", order)
	}
}

// Regression test for Task 4: pooled 64 KiB reader handles lines > 64 KiB cleanly
// and enforces hard 1 MiB max SSE line cap returning StateUpstreamError instead of OOM.
func TestPooledSSEReaderHandlesLargeValidLineAndRejectsOver1MiB(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if r.Header.Get("X-Request-ID") == "req_over_limit" {
			// > 1 MiB single SSE line without newline.
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\""+strings.Repeat("x", maxSSELineBytes+1024)+"\"}}]}\n\n")
			return
		}
		// Valid 128 KiB line (> 64 KiB pooled buffer, < 1 MiB cap).
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\""+strings.Repeat("y", 128<<10)+"\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	states := map[string]lifecycle.State{}
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		states[rc.ID] = rc.TerminalState()
		mu.Unlock()
	}))
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// 128 KiB line must succeed.
	reqOK, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"ok"}]}`))
	reqOK.Header.Set("Content-Type", "application/json")
	reqOK.Header.Set("X-Request-ID", "req_128k")
	respOK, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, respOK.Body)
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("expected 128KiB SSE line to succeed, got %d", respOK.StatusCode)
	}

	// > 1 MiB line must fail as upstream_error (502 pre-header).
	reqBig, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"big"}]}`))
	reqBig.Header.Set("Content-Type", "application/json")
	reqBig.Header.Set("X-Request-ID", "req_over_limit")
	respBig, err := http.DefaultClient.Do(reqBig)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, respBig.Body)
	_ = respBig.Body.Close()
	if respBig.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on >1MiB SSE line, got %d", respBig.StatusCode)
	}

	mu.Lock()
	defer mu.Unlock()
	if states["req_128k"] != lifecycle.StateCompleted {
		t.Fatalf("expected req_128k completed, got %s", states["req_128k"])
	}
	if states["req_over_limit"] != lifecycle.StateUpstreamError {
		t.Fatalf("expected req_over_limit upstream_error, got %s", states["req_over_limit"])
	}
}

// Regression test for Task 5: initial unhealthy state, cached /readyz (zero extra upstream probes),
// passive tripping on real-traffic 5xx, and single-probe half-open recovery.
func TestHealthGateCachedReadyzPassiveTripAndHalfOpenRecovery(t *testing.T) {
	var healthHits atomic.Int32
	var upstreamFail atomic.Bool
	var blockHalfOpen atomic.Bool
	probeEntered := make(chan struct{}, 4)
	releaseProbe := make(chan struct{})

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			healthHits.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		if blockHalfOpen.Load() {
			probeEntered <- struct{}{}
			<-releaseProbe
		}
		if upstreamFail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":"boom"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer upSrv.Close()

	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithUnhealthyThreshold(2),
		WithHalfOpenAfter(60*time.Millisecond),
	)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// Starts unhealthy before first probe; /readyz returns 503 with 0 upstream probes.
	r0, err := http.Get(gwSrv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	_ = r0.Body.Close()
	if r0.StatusCode != http.StatusServiceUnavailable || healthHits.Load() != 0 {
		t.Fatalf("expected initial /readyz=503 with 0 upstream hits, got status=%d hits=%d", r0.StatusCode, healthHits.Load())
	}

	// Single sync probe makes gate healthy.
	mustProbeHealthy(t, gw)
	if healthHits.Load() != 1 {
		t.Fatalf("expected 1 health hit from ProbeOnce, got %d", healthHits.Load())
	}

	// 5 calls to /readyz must return 200 purely from cached state (0 extra upstream hits).
	for i := 0; i < 5; i++ {
		rz, err := http.Get(gwSrv.URL + "/readyz")
		if err != nil {
			t.Fatal(err)
		}
		_ = rz.Body.Close()
		if rz.StatusCode != http.StatusOK {
			t.Fatalf("expected cached /readyz=200, got %d", rz.StatusCode)
		}
	}
	if healthHits.Load() != 1 {
		t.Fatalf("/readyz must NOT probe upstream on every call; got %d health hits", healthHits.Load())
	}

	// Passive trip: 2 consecutive real-traffic 500s open the gate!
	upstreamFail.Store(true)
	for i := 0; i < 2; i++ {
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected 500 on call %d, got %d", i+1, resp.StatusCode)
		}
	}
	if gw.IsUpstreamHealthy() {
		t.Fatal("expected passive trip to open health gate after 2 consecutive 5xx")
	}
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), "infergate_upstream_healthy"); got != 0 {
		t.Fatalf("expected infergate_upstream_healthy=0 after passive trip, got %v", got)
	}

	// Immediate request fast-fails with 503.
	rFast503, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rFast503.Body.Close()
	if rFast503.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while circuit open, got %d", rFast503.StatusCode)
	}

	// Wait for halfOpenAfter, then verify SINGLE-probe half-open recovery.
	time.Sleep(75 * time.Millisecond)
	upstreamFail.Store(false)
	blockHalfOpen.Store(true)

	probeDone := make(chan int, 1)
	go func() {
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"probe"}]}`))
		if err != nil {
			probeDone <- 0
			return
		}
		_ = resp.Body.Close()
		probeDone <- resp.StatusCode
	}()

	select {
	case <-probeEntered:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("half-open probe did not reach upstream")
	}

	// Concurrent second request while half-open probe is in flight MUST be rejected with 503.
	rConcurrent, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"concurrent"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rConcurrent.Body.Close()
	if rConcurrent.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for concurrent request during half-open single-probe, got %d", rConcurrent.StatusCode)
	}

	// Release probe -> succeeds -> closes circuit!
	close(releaseProbe)
	if code := <-probeDone; code != http.StatusOK {
		t.Fatalf("expected half-open probe 200, got %d", code)
	}
	if !gw.IsUpstreamHealthy() || gw.HealthState() != "closed" {
		t.Fatalf("expected circuit closed after half-open probe success, healthy=%v state=%s", gw.IsUpstreamHealthy(), gw.HealthState())
	}
	if got := metricFloat(t, scrapeMetrics(t, gwSrv.URL), "infergate_upstream_healthy"); got != 1 {
		t.Fatalf("expected infergate_upstream_healthy=1 after recovery, got %v", got)
	}

	// Half-open probe failure must immediately re-open circuit; dial failure must also passively trip.
	blockHalfOpen.Store(false)
	upstreamFail.Store(true)
	for i := 0; i < 2; i++ {
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"trip2"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if gw.HealthState() != "open" {
		t.Fatalf("expected open state after 2nd passive trip, got %s", gw.HealthState())
	}
	time.Sleep(75 * time.Millisecond)
	rFailProbe, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"m","stream":false,"messages":[{"role":"user","content":"failprobe"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rFailProbe.Body.Close()
	if rFailProbe.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected failing half-open probe to return upstream 500, got %d", rFailProbe.StatusCode)
	}
	if gw.HealthState() != "open" || gw.IsUpstreamHealthy() {
		t.Fatalf("expected failed half-open probe to immediately re-open gate, state=%s healthy=%v", gw.HealthState(), gw.IsUpstreamHealthy())
	}
}
