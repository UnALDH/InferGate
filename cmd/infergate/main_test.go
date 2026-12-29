package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/upstream"
)

func waitForReady(t *testing.T, baseURL string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server at %s never became ready within %v", baseURL, timeout)
}

func waitForQueued(t *testing.T, baseURL string, minQueued int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/api/status")
		if err == nil {
			var st map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&st)
			_ = resp.Body.Close()
			if q, ok := st["queued"].(float64); ok && int(q) >= minQueued {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queued count at %s did not reach %d within %v", baseURL, minQueued, timeout)
}

// Regression test for Task 6: on shutdown signal, queued requests fail-fast with 503 shutting_down,
// while running streams are allowed to complete within shutdown_grace_ms.
func TestGracefulShutdownFailFastsQueuedAndDrainsRunning(t *testing.T) {
	runningStarted := make(chan struct{}, 1)
	releaseRunning := make(chan struct{})

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
		flusher.Flush()
		select {
		case runningStarted <- struct{}{}:
		default:
		}
		<-releaseRunning
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk2\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upSrv.Close()

	cfg := config.Default()
	cfg.Server.ShutdownGraceMs = 1000
	cfg.Upstream.BaseURL = upSrv.URL
	cfg.Upstream.HealthIntervalMs = 5000
	cfg.Scheduler.MaxConcurrency = 1
	cfg.Scheduler.MaxQueueSize = 4

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	baseURL := "http://" + ln.Addr().String()

	srvCtx, cancelSrv := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(srvCtx, cfg, ln)
	}()

	waitForReady(t, baseURL, 500*time.Millisecond)

	// Start 1 running stream occupying the single concurrency slot.
	runRespCh := make(chan string, 1)
	go func() {
		resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"running"}]}`))
		if err != nil {
			runRespCh <- "ERR:" + err.Error()
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		runRespCh <- string(b)
	}()

	select {
	case <-runningStarted:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("running stream did not start")
	}

	// Start 1 queued request.
	type queuedRes struct {
		status int
		body   string
	}
	queuedCh := make(chan queuedRes, 1)
	go func() {
		resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"queued"}]}`))
		if err != nil {
			queuedCh <- queuedRes{status: 0, body: err.Error()}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		queuedCh <- queuedRes{status: resp.StatusCode, body: string(b)}
	}()

	waitForQueued(t, baseURL, 1, 500*time.Millisecond)

	// Trigger graceful shutdown!
	cancelSrv()

	// Queued request MUST fail-fast with 503 shutting_down BEFORE we release the running stream.
	select {
	case qr := <-queuedCh:
		if qr.status != http.StatusServiceUnavailable || !strings.Contains(qr.body, "shutting_down") {
			t.Fatalf("expected queued request to fail-fast with 503 shutting_down, got status=%d body=%q", qr.status, qr.body)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("queued request did not fail-fast during shutdown")
	}

	// Release running stream -> it must complete cleanly within grace and runServer must return nil.
	close(releaseRunning)
	select {
	case body := <-runRespCh:
		if !strings.Contains(body, "chunk2") || !strings.Contains(body, "[DONE]") {
			t.Fatalf("running stream did not finish cleanly within grace: %q", body)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("running stream did not finish")
	}

	if err := <-runDone; err != nil {
		t.Fatalf("expected clean nil shutdown error, got %v", err)
	}
}

// Regression test for Task 6 + P1 #2: when a running stream exceeds shutdown_grace_ms,
// runServer cancels baseCtx before upstream contexts, cancels remaining upstream contexts,
// finalizes as terminal_state="canceled_streaming" (never upstream_error), and drains active requests.
func TestGracefulShutdownCancelsUpstreamAfterGraceExpires(t *testing.T) {
	for _, propagate := range []bool{true, false} {
		t.Run(fmt.Sprintf("propagate_cancel=%v", propagate), func(t *testing.T) {
			upStarted := make(chan struct{}, 1)
			upCanceled := make(chan struct{}, 1)

			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				flusher := w.(http.Flusher)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
				flusher.Flush()
				select {
				case upStarted <- struct{}{}:
				default:
				}
				<-r.Context().Done()
				select {
				case upCanceled <- struct{}{}:
				default:
				}
			}))
			defer upSrv.Close()

			cfg := config.Default()
			cfg.Server.ShutdownGraceMs = 80
			cfg.Upstream.BaseURL = upSrv.URL
			cfg.Upstream.HealthIntervalMs = 5000
			p := propagate
			cfg.Upstream.PropagateCancel = &p

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			baseURL := "http://" + ln.Addr().String()

			reg := lifecycle.NewRegistry()
			var (
				finMu  sync.Mutex
				states []lifecycle.State
			)
			srvCtx, cancelSrv := context.WithCancel(context.Background())
			runDone := make(chan error, 1)
			go func() {
				runDone <- runServer(srvCtx, cfg, ln,
					upstream.WithRegistry(reg),
					upstream.WithOnFinalize(func(rc *lifecycle.RequestContext) {
						finMu.Lock()
						states = append(states, rc.TerminalState())
						finMu.Unlock()
					}),
				)
			}()

			waitForReady(t, baseURL, 500*time.Millisecond)

			clientDone := make(chan struct{})
			go func() {
				defer close(clientDone)
				resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json",
					strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hang"}]}`))
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}()

			select {
			case <-upStarted:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("upstream stream never started")
			}

			cancelSrv()

			select {
			case <-upCanceled:
			case <-time.After(1 * time.Second):
				t.Fatal("expected remaining upstream context to be canceled after shutdown_grace_ms")
			}

			if err := <-runDone; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected context.DeadlineExceeded from Shutdown after grace timeout, got %v", err)
			}
			<-clientDone

			if cnt := reg.ActiveCount(); cnt != 0 {
				t.Fatalf("expected ActiveCount=0 on runServer exit, got %d", cnt)
			}
			finMu.Lock()
			gotStates := append([]lifecycle.State(nil), states...)
			finMu.Unlock()
			if len(gotStates) != 1 || gotStates[0].String() != "canceled_streaming" {
				t.Fatalf("expected single terminal_state=canceled_streaming, got %v", gotStates)
			}
		})
	}
}

// Regression test for P2 #2: shutdown_grace_ms == 0 must still let freshly-drained queued
// handlers flush HTTP 503 shutting_down cleanly (never EOF/reset) while force-canceling hung streams.
func TestGracefulShutdownZeroGracePreservesDrained503AndCancelsRunning(t *testing.T) {
	upStarted := make(chan struct{}, 1)
	upCanceled := make(chan struct{}, 1)

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk1\"}}]}\n\n")
		flusher.Flush()
		select {
		case upStarted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
		select {
		case upCanceled <- struct{}{}:
		default:
		}
	}))
	defer upSrv.Close()

	cfg := config.Default()
	cfg.Server.ShutdownGraceMs = 0
	cfg.Upstream.BaseURL = upSrv.URL
	cfg.Upstream.HealthIntervalMs = 5000
	cfg.Scheduler.MaxConcurrency = 1
	cfg.Scheduler.MaxQueueSize = 4

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	baseURL := "http://" + ln.Addr().String()

	reg := lifecycle.NewRegistry()
	var (
		finMu  sync.Mutex
		states = make(map[string]int)
	)
	srvCtx, cancelSrv := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(srvCtx, cfg, ln,
			upstream.WithRegistry(reg),
			upstream.WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				states[rc.TerminalState().String()]++
				finMu.Unlock()
			}),
		)
	}()

	waitForReady(t, baseURL, 500*time.Millisecond)

	// Start 1 hung running stream.
	runClientDone := make(chan struct{})
	go func() {
		defer close(runClientDone)
		resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"running"}]}`))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-upStarted:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("running stream never started")
	}

	// Start 1 queued request.
	type queuedRes struct {
		status int
		body   string
	}
	queuedCh := make(chan queuedRes, 1)
	go func() {
		resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"queued"}]}`))
		if err != nil {
			queuedCh <- queuedRes{status: 0, body: err.Error()}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		queuedCh <- queuedRes{status: resp.StatusCode, body: string(b)}
	}()

	waitForQueued(t, baseURL, 1, 500*time.Millisecond)

	// Trigger shutdown with shutdown_grace_ms == 0.
	cancelSrv()

	select {
	case qr := <-queuedCh:
		if qr.status != http.StatusServiceUnavailable || !strings.Contains(qr.body, "shutting_down") {
			t.Fatalf("expected 503 shutting_down with shutdown_grace_ms=0, got status=%d body=%q", qr.status, qr.body)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("queued request did not return during zero-grace shutdown")
	}

	select {
	case <-upCanceled:
	case <-time.After(1 * time.Second):
		t.Fatal("running upstream context was not canceled during zero-grace shutdown")
	}

	if err := <-runDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded for hung stream with grace=0, got %v", err)
	}
	<-runClientDone

	if cnt := reg.ActiveCount(); cnt != 0 {
		t.Fatalf("expected ActiveCount=0 on exit, got %d", cnt)
	}
	finMu.Lock()
	gotQueued := states["canceled_in_queue"]
	gotStream := states["canceled_streaming"]
	finMu.Unlock()
	if gotQueued != 1 || gotStream != 1 {
		t.Fatalf("expected {canceled_in_queue:1, canceled_streaming:1}, got %v", states)
	}
}

// Regression test for P2 #2: if startup ctx is already canceled or cancels during ProbeOnce,
// runServer returns cleanly BEFORE net.Listen and without spawning StartHealthLoop or srv.Serve.
func TestRunServerCanceledStartupContextSkipsListen(t *testing.T) {
	// Occupy a local port so any unintended net.Listen would fail with EADDRINUSE.
	occupiedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupiedLn.Close()

	t.Run("pre_canceled_ctx", func(t *testing.T) {
		var probes atomic.Int64
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			probes.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer upSrv.Close()

		cfg := config.Default()
		cfg.Server.ListenAddr = occupiedLn.Addr().String()
		cfg.Upstream.BaseURL = upSrv.URL
		cfg.Upstream.HealthIntervalMs = 50

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := runServer(ctx, cfg, nil); err != nil {
			t.Fatalf("expected nil on pre-canceled startup ctx, got %v", err)
		}
		if probes.Load() != 0 {
			t.Fatalf("expected 0 upstream health probes on pre-canceled ctx, got %d", probes.Load())
		}
	})

	t.Run("canceled_during_initial_probe", func(t *testing.T) {
		probeStarted := make(chan struct{}, 1)
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case probeStarted <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		}))
		defer upSrv.Close()

		cfg := config.Default()
		cfg.Server.ListenAddr = occupiedLn.Addr().String()
		cfg.Upstream.BaseURL = upSrv.URL
		cfg.Upstream.HealthIntervalMs = 50

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runServer(ctx, cfg, nil)
		}()

		select {
		case <-probeStarted:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("initial ProbeOnce did not start")
		}
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("expected nil when ctx canceled during ProbeOnce (must skip net.Listen), got %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("runServer did not return promptly after ctx canceled during ProbeOnce")
		}
	})
}

// Regression test for P1 #3: startup/listen errors must cause runMain to return non-zero exit code.
func TestRunMainExitsNonZeroOnErrors(t *testing.T) {
	t.Run("missing_config_returns_1", func(t *testing.T) {
		code := runMain([]string{"-config", filepath.Join(t.TempDir(), "does-not-exist.yaml")})
		if code != 1 {
			t.Fatalf("runMain missing config exit code=%d, want 1", code)
		}
	})

	t.Run("listen_eaddrinuse_returns_1", func(t *testing.T) {
		occupiedLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer occupiedLn.Close()

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer upSrv.Close()

		cfgPath := filepath.Join(t.TempDir(), "conflict.yaml")
		cfgYAML := fmt.Sprintf("server:\n  listen_addr: %q\nupstream:\n  base_url: %q\n",
			occupiedLn.Addr().String(), upSrv.URL)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		code := runMain([]string{"-config", cfgPath})
		if code != 1 {
			t.Fatalf("runMain EADDRINUSE exit code=%d, want 1", code)
		}
	})
}

// Regression test for Task 7: buildDriver wires ratelimit.enabled=true and config fields cleanly.
func TestBuildDriverWiresRateLimitAndProxyConfig(t *testing.T) {
	cfg := config.Default()
	cfg.Upstream.APIKey = "sk-test"
	cfg.Upstream.ForwardMockHeaders = true
	cfg.Scheduler.TrustPriorityHeader = true
	cfg.RateLimit.Enabled = true
	cfg.RateLimit.RPM = 2
	cfg.RateLimit.TPM = 1000
	cfg.RateLimit.ReserveCompletionCap = 64

	driver, err := buildDriver(cfg)
	if err != nil {
		t.Fatalf("buildDriver failed: %v", err)
	}
	if driver.RateLimiter() == nil {
		t.Fatal("expected non-nil RateLimiter when ratelimit.enabled=true")
	}

	cfg.RateLimit.Enabled = false
	driverOff, err := buildDriver(cfg)
	if err != nil {
		t.Fatalf("buildDriver with ratelimit disabled failed: %v", err)
	}
	if driverOff.RateLimiter() != nil {
		t.Fatal("expected nil RateLimiter when ratelimit.enabled=false")
	}
}
