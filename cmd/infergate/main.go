package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/ratelimit"
	"github.com/UnALDH/InferGate/internal/scheduler"
	"github.com/UnALDH/InferGate/internal/upstream"
)

const (
	zeroGraceFlushWindow = 100 * time.Millisecond
	forcedDrainTimeout   = 250 * time.Millisecond
)

func buildDriver(cfg *config.Config, extraOpts ...upstream.DriverOption) (*upstream.HTTPDriver, error) {
	var wq scheduler.WaitQueue = scheduler.NewFIFOQueue()
	if cfg.Scheduler.Policy == "virtual_deadline" {
		wq = scheduler.NewVirtualDeadlineQueue()
	}
	sched := scheduler.New(cfg.Scheduler.MaxConcurrency, cfg.Scheduler.MaxQueueSize, wq)
	opts := []upstream.DriverOption{
		upstream.WithPolicy(cfg.Scheduler.Policy),
		upstream.WithScheduler(sched),
		upstream.WithTimeouts(cfg.Timeouts),
		upstream.WithAPIKey(cfg.Upstream.APIKey),
		upstream.WithForwardMockHeaders(cfg.Upstream.ForwardMockHeaders),
		upstream.WithTrustPriorityHeader(cfg.Scheduler.TrustPriorityHeader),
		upstream.WithUnhealthyThreshold(cfg.Upstream.UnhealthyThreshold),
		upstream.WithHalfOpenAfter(time.Duration(cfg.Upstream.HealthIntervalMs) * time.Millisecond),
		upstream.WithOnFinalize(func(rc *lifecycle.RequestContext) {
			log.Printf("req=%s state=%s queue_wait=%v ttft=%v e2e=%v chunks=%d",
				rc.ID, rc.TerminalState(), rc.QueueWait(), rc.TTFT(), rc.E2E(), rc.Chunks())
		}),
	}
	if cfg.RateLimit.Enabled {
		limiter, err := ratelimit.New(cfg.RateLimit.RPM, cfg.RateLimit.TPM, cfg.RateLimit.ReserveCompletionCap)
		if err != nil {
			return nil, fmt.Errorf("init rate limiter: %w", err)
		}
		opts = append(opts, upstream.WithRateLimiter(limiter))
	}
	opts = append(opts, extraOpts...)
	return upstream.NewHTTPDriver(
		cfg.Upstream.BaseURL,
		cfg.Upstream.HealthPath,
		cfg.ShouldPropagateCancel(),
		opts...,
	), nil
}

func waitForActiveDrain(driver *upstream.HTTPDriver, maxWait time.Duration) {
	if driver == nil || driver.ActiveCount() == 0 {
		return
	}
	deadline := time.Now().Add(maxWait)
	for driver.ActiveCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
}

func runServer(ctx context.Context, cfg *config.Config, ln net.Listener, extraOpts ...upstream.DriverOption) error {
	driver, err := buildDriver(cfg, extraOpts...)
	if err != nil {
		return err
	}
	defer driver.CloseIdleConnections()

	if ctx.Err() != nil {
		if ln != nil {
			_ = ln.Close()
		}
		return nil
	}

	// Run one synchronous health probe before serving so /readyz and traffic gates
	// reflect true upstream readiness from the very first request.
	if err := driver.ProbeOnce(ctx, cfg.Upstream.UnhealthyThreshold); err != nil && ctx.Err() == nil {
		log.Printf("initial upstream health probe failed (starting not_ready): %v", err)
	}

	if ctx.Err() != nil {
		if ln != nil {
			_ = ln.Close()
		}
		return nil
	}

	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", cfg.Server.ListenAddr)
		if err != nil {
			return fmt.Errorf("listen %s: %w", cfg.Server.ListenAddr, err)
		}
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())
	// LIFO defer order guarantees cancelBase() executes BEFORE driver.CancelUpstream(),
	// and active requests finish draining BEFORE CloseIdleConnections() runs.
	defer waitForActiveDrain(driver, forcedDrainTimeout)
	defer driver.CancelUpstream()
	defer cancelBase()

	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           driver.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return baseCtx
		},
	}

	healthCtx, stopHealth := context.WithCancel(context.Background())
	var healthWG sync.WaitGroup
	healthWG.Add(1)
	go func() {
		defer healthWG.Done()
		driver.StartHealthLoop(healthCtx, time.Duration(cfg.Upstream.HealthIntervalMs)*time.Millisecond, cfg.Upstream.UnhealthyThreshold)
	}()
	defer func() {
		stopHealth()
		healthWG.Wait()
	}()

	serveErrCh := make(chan error, 1)
	go func() {
		log.Printf("infergate listening on %s -> upstream %s (policy=%s concurrency=%d queue=%d propagate_cancel=%v ratelimit=%v)",
			ln.Addr().String(), cfg.Upstream.BaseURL, cfg.Scheduler.Policy,
			cfg.Scheduler.MaxConcurrency, cfg.Scheduler.MaxQueueSize, cfg.ShouldPropagateCancel(), cfg.RateLimit.Enabled)
		serveErrCh <- srv.Serve(ln)
	}()

	select {
	case err := <-serveErrCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
	}

	stopHealth()
	drained := driver.BeginShutdown()
	log.Printf("infergate shutting down (grace=%dms drained_queued=%d)", cfg.Server.ShutdownGraceMs, drained)

	grace := time.Duration(cfg.Server.ShutdownGraceMs) * time.Millisecond
	if grace <= 0 {
		// Permit freshly-drained queued handlers to finish flushing 503 shutting_down
		// before forcefully closing active sockets.
		grace = zeroGraceFlushWindow
	}
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), grace)
	defer cancelShutdown()

	shutdownErr := srv.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		log.Printf("infergate graceful shutdown error (canceling remaining upstream contexts): %v", shutdownErr)
		// Cancel request contexts BEFORE upstream contexts so handlers observe client/shutdown
		// cancellation rather than classifying upstream cancel as StateUpstreamError.
		cancelBase()
		driver.CancelUpstream()
		_ = srv.Close()
		waitForActiveDrain(driver, forcedDrainTimeout)
	}

	serveErr := <-serveErrCh
	healthWG.Wait()
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	return shutdownErr
}

func runMain(args []string) int {
	fs := flag.NewFlagSet("infergate", flag.ContinueOnError)
	cfgPath := fs.String("config", "configs/gateway-mock.yaml", "path to YAML config")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Printf("load config failed: %v", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := runServer(ctx, cfg, nil); err != nil {
		log.Printf("infergate exited with error: %v", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(runMain(os.Args[1:]))
}
