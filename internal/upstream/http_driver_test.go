package upstream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/mockbackend"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

func mustProbeHealthy(t *testing.T, gw *HTTPDriver) {
	t.Helper()
	if err := gw.ProbeOnce(context.Background(), 0); err != nil {
		t.Fatalf("initial health probe failed: %v", err)
	}
}

func TestRespectCancelReleasesSlotImmediately(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          10 * time.Millisecond,
		TokenInterval: 20 * time.Millisecond,
		TotalTokens:   100,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	reqBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for chunks := 0; chunks < 5; {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("unexpected read err at chunk %d: %v", chunks, err)
		}
		if strings.HasPrefix(line, "data: {") {
			chunks++
		}
	}
	cancel()
	_ = resp.Body.Close()

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if mock.Stats().ActiveSlots == 0 && mock.Stats().SavedTokens >= 90 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected active_slots=0 and saved_tokens>=90 quickly, got %+v", mock.Stats())
}

func TestIgnoreCancelHoldsSlotAndWastesTokens(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   20,
		RespectCancel: false,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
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
	cancel()
	_ = resp.Body.Close()

	time.Sleep(30 * time.Millisecond)
	if got := mock.Stats().ActiveSlots; got != 1 {
		t.Fatalf("expected mock to keep holding slot (1) when respect_cancel=false, got %d", got)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		st := mock.Stats()
		if st.ActiveSlots == 0 && st.WastedTokens >= 10 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected mock to finish wasting tokens and release slot, got %+v", mock.Stats())
}

func TestGatewayPropagateCancelFalseKeepsBackendRunning(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   20,
		RespectCancel: true, // backend WOULD stop if notified!
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", false,
		WithScheduler(scheduler.New(1, 4, scheduler.NewFIFOQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for chunks := 0; chunks < 2; {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(line, "data: {") {
			chunks++
		}
	}
	cancel()
	_ = resp.Body.Close()

	time.Sleep(40 * time.Millisecond)
	if mock.Stats().ActiveSlots != 1 || gw.Scheduler().Stats().InFlight != 1 {
		t.Fatalf("expected both mock slot and gateway slot held when propagate_cancel=false: mock=%+v gw=%+v",
			mock.Stats(), gw.Scheduler().Stats())
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if mock.Stats().ActiveSlots == 0 && gw.Scheduler().Stats().InFlight == 0 {
			if mock.Stats().SavedTokens != 0 {
				t.Fatalf("expected 0 saved tokens when gateway did not propagate cancel, got %+v", mock.Stats())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for drain: mock=%+v gw=%+v", mock.Stats(), gw.Scheduler().Stats())
}

func TestQueueFullReturns429WithRetryAfter(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          100 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   5,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithScheduler(scheduler.New(1, 0, scheduler.NewFIFOQueue())),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"hold"}]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) && gw.Scheduler().Stats().InFlight == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reject"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("expected Retry-After: 1, got %q", resp.Header.Get("Retry-After"))
	}
	wg.Wait()
}

func TestTTFTTimeoutReturns504PreHeader(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      1,
		TTFT:          500 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   5,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	var gotState lifecycle.State
	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       60,
			StreamIdleTimeoutMs: 500,
			MaxRequestTimeoutMs: 2000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) { gotState = rc.TerminalState() }),
	)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"slow"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 on TTFT timeout, got %d", resp.StatusCode)
	}
	if gotState != lifecycle.StateTTFTTimeout {
		t.Fatalf("expected terminal state ttft_timeout, got %s", gotState)
	}
}

func TestStreamIdleTimeoutEmitsSSEErrorNotDONE(t *testing.T) {
	upHandlerDone := make(chan struct{})
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		defer close(upHandlerDone)
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		flusher.Flush()
		<-r.Context().Done()
	}))
	defer upSrv.Close()

	baseG := runtime.NumGoroutine()
	var stateMu sync.Mutex
	var gotState lifecycle.State
	gw := NewHTTPDriver(upSrv.URL, "/health", true,
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      1000,
			TTFTTimeoutMs:       1000,
			StreamIdleTimeoutMs: 80,
			MaxRequestTimeoutMs: 2000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			stateMu.Lock()
			gotState = rc.TerminalState()
			stateMu.Unlock()
		}),
	)
	defer gw.CloseIdleConnections()
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()

	resp, err := client.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"stall"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	s := string(body)
	if !strings.Contains(s, "event: error") || !strings.Contains(s, "stream_idle_timeout") {
		t.Fatalf("expected SSE error event, got %q", s)
	}
	if strings.Contains(s, "[DONE]") {
		t.Fatalf("must NOT emit [DONE] on mid-stream idle timeout, got %q", s)
	}
	stateMu.Lock()
	st := gotState
	stateMu.Unlock()
	if st != lifecycle.StateStreamIdleTimeout {
		t.Fatalf("expected terminal state stream_idle_timeout, got %s", st)
	}

	// Verify our upstream handler goroutine actually exits before checking global goroutine count.
	select {
	case <-upHandlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for upstream handler goroutine to exit")
	}

	// Explicitly close test servers and idle keep-alive pools before checking goroutine drop.
	client.CloseIdleConnections()
	gwSrv.Close()
	gw.CloseIdleConnections()
	upSrv.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > baseG+3 {
		time.Sleep(10 * time.Millisecond)
	}
	if gotG := runtime.NumGoroutine(); gotG > baseG+3 {
		t.Fatalf("goroutine leak: got %d, base %d", gotG, baseG)
	}
}

func TestPreservesToolsFieldAndHealthzReadyz(t *testing.T) {
	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      2,
		TTFT:          1 * time.Millisecond,
		TokenInterval: 1 * time.Millisecond,
		TotalTokens:   3,
		RespectCancel: true,
	})
	mockSrv := httptest.NewServer(mock.Handler())
	defer mockSrv.Close()

	gw := NewHTTPDriver(mockSrv.URL, "/health", true)
	mustProbeHealthy(t, gw)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	r1, err := http.Get(gwSrv.URL + "/healthz")
	if err != nil || r1.StatusCode != 200 {
		t.Fatalf("healthz failed: err=%v resp=%v", err, r1)
	}
	r1.Body.Close()

	r2, err := http.Get(gwSrv.URL + "/readyz")
	if err != nil || r2.StatusCode != 200 {
		t.Fatalf("readyz failed: err=%v resp=%v", err, r2)
	}
	r2.Body.Close()

	payload := `{"model":"mock","stream":false,"tools":[{"type":"function","function":{"name":"get_weather"}}],"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"weather?"}]}`
	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", bytes.NewBufferString(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, string(b))
	}
	var forwarded map[string]any
	if err := json.Unmarshal(mock.LastRawBody(), &forwarded); err != nil {
		t.Fatal(err)
	}
	if _, ok := forwarded["tools"]; !ok {
		t.Fatalf("expected tools field to be forwarded verbatim, got %s", string(mock.LastRawBody()))
	}
	if _, ok := forwarded["stream_options"]; !ok {
		t.Fatalf("expected stream_options field to be forwarded verbatim, got %s", string(mock.LastRawBody()))
	}
}
