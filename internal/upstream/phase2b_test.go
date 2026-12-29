package upstream

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/mockbackend"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

func TestMetricsExposesTwelveMetricsWithoutFakeZeroHistogramSamples(t *testing.T) {
	mock := mockbackend.New(mockbackend.DefaultOptions())
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Get(gwSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	text := string(body)

	count := 0
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "# HELP infergate_") {
			count++
		}
		if strings.Contains(line, "_seconds_count") && !strings.HasSuffix(line, " 0") {
			t.Fatalf("expected zero histogram samples before traffic, got %q", line)
		}
	}
	if count != 12 {
		t.Fatalf("expected exactly 12 infergate Prometheus metrics, got %d:\n%s", count, text)
	}
}

func TestMidStreamAndPreHeaderSSEErrorsFinalizedAsUpstreamError(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      2,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 5 * time.Millisecond,
		TotalTokens:   20,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithForwardMockHeaders(true),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	// Mid-stream error after 3 tokens.
	req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"fail mid"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Mock-Fail-After-Tokens", "3")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), "event: error") {
		t.Fatalf("expected SSE error event, got %q", string(body))
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateUpstreamError {
		t.Fatalf("expected StateUpstreamError on mid-stream event:error, got %s", st)
	}

	// Pre-header event: error must return 502, NOT 200.
	preErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: error\ndata: {\"error\":\"boom\"}\n\n")
	}))
	defer preErrSrv.Close()

	gw2 := NewHTTPDriver(preErrSrv.URL, "/health", true)
	mustProbeHealthy(t, gw2)
	gw2Srv := httptest.NewServer(gw2.Handler())
	defer gw2Srv.Close()
	r2, err := http.Post(gw2Srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"pre err"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on pre-header event:error, got %d", r2.StatusCode)
	}
}

func TestExplicitDeletePlusTTFTTimeoutNoDoubleWriteWhenPropagateFalse(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   1,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			mock.Handler().ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(180 * time.Millisecond)
	}))
	defer mockSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(mockSrv.URL, "/health", false,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       90,
			StreamIdleTimeoutMs: 500,
			MaxRequestTimeoutMs: 1000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			gotState = rc.TerminalState()
			mu.Unlock()
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	respCh := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"stall"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_del_ttft")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			respCh <- resp
		}
	}()

	time.Sleep(30 * time.Millisecond)
	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_del_ttft", nil)
	delResp, _ := http.DefaultClient.Do(delReq)
	_ = delResp.Body.Close()

	resp := <-respCh
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 499 {
		t.Fatalf("expected single 499 response, got %d body=%q", resp.StatusCode, string(body))
	}
	if strings.Count(string(body), `"error"`) != 1 {
		t.Fatalf("double write detected! body=%q", string(body))
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateCanceledStreaming {
		t.Fatalf("expected StateCanceledStreaming, got %s", st)
	}
}

func TestDuplicateRequestIDReturns409AndInvalidIDSanitized(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      2,
		TTFT:          120 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   2,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"1"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "dup_id_1")
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}()

	time.Sleep(20 * time.Millisecond)
	req2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"2"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Request-ID", "dup_id_1")
	r2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for duplicate live X-Request-ID, got %d", r2.StatusCode)
	}
	wg.Wait()

	// Malicious X-Request-ID must be replaced with generated safe ID.
	if isValidRequestID("a\"}}\n\nevent: fake") {
		t.Fatal("malicious request ID must be rejected")
	}
	if clampPriority(999999) != 5 || clampPriority(-999999) != -5 {
		t.Fatal("priority clamping failed")
	}
}

func TestExplicitDeleteCancelsLiveStreamingRequestWithSSEError(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 20 * time.Millisecond,
		TotalTokens:   100,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 4, scheduler.NewVirtualDeadlineQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"cancel me"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", "req_explicit_stream")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	for chunks := 0; chunks < 3; {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(line, "data: {") {
			chunks++
		}
	}

	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_explicit_stream", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	var res map[string]any
	_ = json.NewDecoder(delResp.Body).Decode(&res)
	_ = delResp.Body.Close()
	if delResp.StatusCode != 200 || res["cancelled"] != true {
		t.Fatalf("expected 200 cancelled=true, got %d %+v", delResp.StatusCode, res)
	}

	rest, _ := io.ReadAll(br)
	restStr := string(rest)
	if !strings.Contains(restStr, "event: error") || !strings.Contains(restStr, "request_cancelled") {
		t.Fatalf("expected explicit SSE error event on DELETE cancel, got %q", restStr)
	}
	if strings.Contains(restStr, "[DONE]") {
		t.Fatalf("must NOT emit [DONE] after explicit DELETE cancel, got %q", restStr)
	}

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if mock.Stats().ActiveSlots == 0 && mock.Stats().SavedTokens >= 90 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected explicit DELETE to free slot quickly, got %+v", mock.Stats())
}

func TestExplicitDeleteCancelsQueuedRequestReturns499NotEmpty200(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          120 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   5,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 4, scheduler.NewFIFOQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"holder"}]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}()

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	qRespCh := make(chan *http.Response, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"queued"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_explicit_queued")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			qRespCh <- resp
		}
	}()

	deadline = time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().Queued == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_explicit_queued", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	var delRes map[string]any
	if err := json.NewDecoder(delResp.Body).Decode(&delRes); err != nil {
		t.Fatalf("decode DELETE response: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK || delRes["cancelled"] != true || delRes["previous_state"] != "queued" {
		t.Fatalf("expected DELETE on queued request to return previous_state=\"queued\", got status=%d body=%+v", delResp.StatusCode, delRes)
	}

	qResp := <-qRespCh
	defer qResp.Body.Close()
	body, _ := io.ReadAll(qResp.Body)
	if qResp.StatusCode != 499 || !strings.Contains(string(body), "request_cancelled") {
		t.Fatalf("expected 499 JSON request_cancelled, got status=%d body=%q", qResp.StatusCode, string(body))
	}
	wg.Wait()
}

func TestNonStreamIgnoresTTFTTimeout(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          80 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   6,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       50,
			StreamIdleTimeoutMs: 500,
			MaxRequestTimeoutMs: 2000,
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"long non-stream"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("non-stream should NOT fail on TTFT timeout; got %d: %s", resp.StatusCode, string(b))
	}
}

func TestQueuedRequestRecordsRealQueueWait(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          80 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   2,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	var mu sync.Mutex
	waits := map[string]time.Duration{}
	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 4, scheduler.NewFIFOQueue())),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			mu.Lock()
			waits[rc.ID] = rc.QueueWait()
			mu.Unlock()
		}),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	send := func(id string) {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"q"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", id)
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}
	wg.Add(1)
	go send("req_holder")
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	wg.Add(1)
	go send("req_waiter")
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if waits["req_holder"] != 0 {
		t.Fatalf("fast-path holder should have 0 QueueWait, got %v", waits["req_holder"])
	}
	if waits["req_waiter"] < 50*time.Millisecond {
		t.Fatalf("expected waiter QueueWait >= 50ms, got %v", waits["req_waiter"])
	}
}

func TestHealthCircuitBreakerOpensAndRecovers(t *testing.T) {
	mock := mockbackend.New(mockbackend.DefaultOptions())
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	if gw.IsUpstreamHealthy() {
		t.Fatal("driver must start unhealthy before first successful probe")
	}
	mustProbeHealthy(t, gw)
	if !gw.IsUpstreamHealthy() {
		t.Fatal("driver must become healthy after first successful probe")
	}
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	r, err := http.Post(mockSrv.URL+"/admin/health?healthy=false", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Body.Close()

	_ = gw.ProbeOnce(context.Background(), 3)
	_ = gw.ProbeOnce(context.Background(), 3)
	if !gw.IsUpstreamHealthy() {
		t.Fatal("circuit opened too early before threshold=3")
	}
	_ = gw.ProbeOnce(context.Background(), 3)
	if gw.IsUpstreamHealthy() {
		t.Fatal("expected circuit breaker to open at threshold=3")
	}

	chatResp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = chatResp.Body.Close()
	if chatResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when circuit open, got %d", chatResp.StatusCode)
	}

	r2, _ := http.Post(mockSrv.URL+"/admin/health?healthy=true", "application/json", nil)
	_ = r2.Body.Close()
	if err := gw.ProbeOnce(context.Background(), 3); err != nil {
		t.Fatalf("expected probe recovery, got %v", err)
	}
	if !gw.IsUpstreamHealthy() {
		t.Fatal("expected circuit breaker to recover")
	}
}

func TestOversizedBodyReturns413(t *testing.T) {
	mock := mockbackend.New(mockbackend.DefaultOptions())
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	oversized := `{"model":"mock","stream":false,"messages":[{"role":"user","content":"` + strings.Repeat("a", 8<<20) + `"}]}`
	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(oversized))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Payload Too Large, got %d: %s", resp.StatusCode, string(body))
	}
	if !strings.Contains(string(body), "payload_too_large") {
		t.Fatalf("expected payload_too_large code, got %s", string(body))
	}
}

func TestReasoningContentCountsAsTokenChunk(t *testing.T) {
	if !isContentTokenChunk([]byte(`{"choices":[{"delta":{"reasoning_content":"step 1"}}]}`)) {
		t.Fatal("expected reasoning_content delta to be counted as a token chunk")
	}
	if isContentTokenChunk([]byte(`{"choices":[{"delta":{"role":"assistant","content":""}}]}`)) {
		t.Fatal("role-only empty delta must not count as a token chunk")
	}
}

func TestMidStreamErrorSuppressesTrailingDONE(t *testing.T) {
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"error\":{\"message\":\"oom\"}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		gotState = rc.TerminalState()
		mu.Unlock()
	}))
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if strings.Contains(string(body), "[DONE]") {
		t.Fatalf("expected trailing [DONE] after error frame to be suppressed, got %q", string(body))
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateUpstreamError {
		t.Fatalf("expected StateUpstreamError, got %s", st)
	}
}

func TestNonStreamClientCancelClosesUpstreamBodyAndFreesSlot(t *testing.T) {
	upCanceled := make(chan struct{}, 1)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		select {
		case upCanceled <- struct{}{}:
		default:
		}
	}))
	defer upSrv.Close()

	var mu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true, WithOnFinalize(func(rc *lifecycle.RequestContext) {
		mu.Lock()
		gotState = rc.TerminalState()
		mu.Unlock()
	}))
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"slow body"}]}`))
	req.Header.Set("Content-Type", "application/json")

	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	time.Sleep(40 * time.Millisecond)
	cancel()

	select {
	case <-upCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected upstream non-stream request to be canceled quickly after client disconnect")
	}
	<-done

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if gw.Scheduler().Stats().InFlight != 0 {
		t.Fatalf("expected gateway inFlight=0 after non-stream cancel, got %+v", gw.Scheduler().Stats())
	}
	mu.Lock()
	st := gotState
	mu.Unlock()
	if st != lifecycle.StateCanceledStreaming {
		t.Fatalf("expected StateCanceledStreaming, got %s", st)
	}
}

func TestQueuedGaugeUpdatesLiveWhileBlocked(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          180 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   2,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 4, scheduler.NewFIFOQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	send := func() {
		defer wg.Done()
		r, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"hold"}]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}

	wg.Add(1)
	go send()
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	wg.Add(1)
	go send()

	sawQueuedGauge := false
	deadline = time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		resp, err := http.Get(gwSrv.URL + "/metrics")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if strings.Contains(string(b), `infergate_inflight_requests{stage="queued"} 1`) {
				sawQueuedGauge = true
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	wg.Wait()
	if !sawQueuedGauge {
		t.Fatal("expected infergate_inflight_requests{stage=\"queued\"} to reflect 1 while request is blocked in queue")
	}
}
