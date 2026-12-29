package main

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPercentileNearestRank(t *testing.T) {
	// Regression test for Bug #5: floor truncation on n=4 hid the 45.79ms P95 outlier.
	vals := []float64{45.79, 27.18, 30.86, 29.02}
	if got := percentile(vals, 0.50); got != 29.02 {
		t.Fatalf("P50 = %.2f, want 29.02", got)
	}
	if got := percentile(vals, 0.95); got != 45.79 {
		t.Fatalf("P95 = %.2f, want 45.79 (nearest-rank must not hide small-sample outlier)", got)
	}
	if got := percentile(vals, 0.99); got != 45.79 {
		t.Fatalf("P99 = %.2f, want 45.79", got)
	}
	if got := percentile(vals, 1.0); got != 45.79 {
		t.Fatalf("P100 = %.2f, want 45.79", got)
	}
	if got := percentile(vals, 0.0); got != 27.18 {
		t.Fatalf("P0 = %.2f, want 27.18", got)
	}
	if got := percentile(nil, 0.95); got != 0 {
		t.Fatalf("empty percentile = %.2f, want 0", got)
	}
	if got := percentile([]float64{12.5}, 0.95); got != 12.5 {
		t.Fatalf("single-element percentile = %.2f, want 12.5", got)
	}
}

func TestRunOneStreamErrorAndDoneClassification(t *testing.T) {
	cases := []struct {
		name        string
		handler     http.HandlerFunc
		wantOutcome string
		wantChunks  int
	}{
		{
			name: "valid stream with DONE and explicit null error field",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"error\":null,\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
				fl.Flush()
				time.Sleep(5 * time.Millisecond)
				fmt.Fprint(w, "data: {\"error\":null,\"choices\":[{\"delta\":{\"content\":\"!\"}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "completed",
			wantChunks:  2,
		},
		{
			name: "regression: EOF without DONE must be classified as error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
				fl.Flush()
				// Close cleanly without emitting data: [DONE]
			},
			wantOutcome: "error",
			wantChunks:  1,
		},
		{
			name: "regression: bare data error JSON without event:error must be error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: {\"error\":{\"code\":\"upstream_boom\",\"message\":\"failed\"}}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "error",
			wantChunks:  1,
		},
		{
			name: "event:error frame must be error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "event: error\ndata: {\"error\":{\"code\":\"stream_idle_timeout\"}}\n\n")
				fl.Flush()
			},
			wantOutcome: "error",
			wantChunks:  1,
		},
		{
			name: "regression: abrupt TCP reset mid-stream (non-EOF readErr) must be error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Fatal("ResponseWriter does not implement http.Hijacker")
				}
				conn, rw, err := hj.Hijack()
				if err != nil {
					t.Fatalf("hijack failed: %v", err)
				}
				// Send chunked HTTP 200 with a valid SSE chunk, then close TCP abruptly without terminal 0-length chunk!
				_, _ = rw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
				chunk := "data: {\"choices\":[{\"delta\":{\"content\":\"cut\"}}]}\n\n"
				_, _ = rw.WriteString(fmt.Sprintf("%x\r\n%s\r\n", len(chunk), chunk))
				_ = rw.Flush()
				_ = conn.Close()
			},
			wantOutcome: "error",
			wantChunks:  1,
		},
		{
			name: "reasoning_content chunks count as content tokens",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think1\"}}]}\n\n")
				fl.Flush()
				time.Sleep(5 * time.Millisecond)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think2\"}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "completed",
			wantChunks:  2,
		},
		{
			name: "empty tool_calls arrays ([] and [ ]) are not counted as tokens",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"tool_calls\":[]}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[ ]}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "completed",
			wantChunks:  0,
		},
		{
			name: "non-empty tool_calls across any choice index count as tokens",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"get_weather\"}}]}}]}\n\n")
				fl.Flush()
				time.Sleep(5 * time.Millisecond)
				fmt.Fprint(w, "data:   {\"choices\":[{\"delta\":{}},{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{}\"}}]}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "completed",
			wantChunks:  2,
		},
		{
			name: "explicit false or empty string error field is non-error",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				fmt.Fprint(w, "data: {\"error\":false,\"choices\":[{\"delta\":{\"content\":\"ok1\"}}]}\n\n")
				fl.Flush()
				time.Sleep(5 * time.Millisecond)
				fmt.Fprint(w, "data: {\"error\":\"\",\"choices\":[{\"delta\":{\"content\":\"ok2\"}}]}\n\n")
				fl.Flush()
				fmt.Fprint(w, "data: [DONE]\n\n")
				fl.Flush()
			},
			wantOutcome: "completed",
			wantChunks:  2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()

			res := runOne(srv.Client(), srv.URL, "test-model", 0, 0, "uniform", "hi", false, 10, 0, 0, 0, "")
			if res.Outcome != tc.wantOutcome {
				t.Fatalf("Outcome = %q, want %q (chunks=%d status=%d)", res.Outcome, tc.wantOutcome, res.Chunks, res.StatusCode)
			}
			if res.Chunks != tc.wantChunks {
				t.Fatalf("Chunks = %d, want %d", res.Chunks, tc.wantChunks)
			}
			if tc.wantOutcome == "completed" && tc.wantChunks == 0 && res.TTFTMs != 0 {
				t.Fatalf("0-chunk stream should have TTFTMs == 0, got %.2f", res.TTFTMs)
			}
			if tc.wantOutcome == "completed" && tc.wantChunks > 0 && res.TTFTMs <= 0 {
				t.Fatalf("completed token stream should have TTFTMs > 0, got %.2f", res.TTFTMs)
			}
			if tc.wantOutcome == "completed" && tc.wantChunks > 1 && res.TPOTMs <= 0 {
				t.Fatalf("completed multi-chunk stream should record TPOTMs > 0, got %.2f", res.TPOTMs)
			}
			if tc.wantOutcome == "error" && res.TPOTMs != 0 {
				t.Fatalf("errored stream must not record TPOTMs, got %.2f", res.TPOTMs)
			}
		})
	}
}

func TestRunOneWillCancelOutcomes(t *testing.T) {
	t.Run("cancels after N chunks and classifies as canceled", func(t *testing.T) {
		var sawCtxCancel atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			for i := 0; i < 20; i++ {
				select {
				case <-r.Context().Done():
					sawCtxCancel.Store(true)
					return
				default:
				}
				fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok%d\"}}]}\n\n", i)
				fl.Flush()
				time.Sleep(10 * time.Millisecond)
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
			fl.Flush()
		}))
		defer srv.Close()

		res := runOne(srv.Client(), srv.URL, "test-model", 0, 0, "uniform", "hi", true, 3, 0, 0, 0, "")
		if res.Outcome != "canceled" {
			t.Fatalf("Outcome = %q, want canceled", res.Outcome)
		}
		if res.Chunks != 3 || res.CanceledAt != 3 {
			t.Fatalf("Chunks=%d CanceledAt=%d, want 3/3", res.Chunks, res.CanceledAt)
		}
		if res.TPOTMs != 0 {
			t.Fatalf("canceled stream must not record TPOTMs, got %.2f", res.TPOTMs)
		}
		deadline := time.Now().Add(2 * time.Second)
		for !sawCtxCancel.Load() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !sawCtxCancel.Load() {
			t.Fatal("expected upstream handler to observe client cancel")
		}
	})

	t.Run("upstream EOF before cancel threshold classifies as error not canceled", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"only1\"}}]}\n\n")
			fl.Flush()
			// Close without [DONE] before reaching cancelAfter=5.
		}))
		defer srv.Close()

		res := runOne(srv.Client(), srv.URL, "test-model", 0, 0, "uniform", "hi", true, 5, 0, 0, 0, "")
		if res.Outcome != "error" {
			t.Fatalf("Outcome = %q, want error", res.Outcome)
		}
		if res.Chunks != 1 || res.CanceledAt != 0 {
			t.Fatalf("Chunks=%d CanceledAt=%d, want 1/0", res.Chunks, res.CanceledAt)
		}
	})

	t.Run("upstream error frame before cancel threshold classifies as error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
			fl.Flush()
			fmt.Fprint(w, "event: error\ndata: {\"error\":{\"code\":\"upstream_boom\"}}\n\n")
			fl.Flush()
		}))
		defer srv.Close()

		res := runOne(srv.Client(), srv.URL, "test-model", 0, 0, "uniform", "hi", true, 5, 0, 0, 0, "")
		if res.Outcome != "error" {
			t.Fatalf("Outcome = %q, want error", res.Outcome)
		}
	})
}

func TestRunOneHTTPStatusCodes(t *testing.T) {
	cases := []struct {
		status      int
		wantOutcome string
	}{
		{http.StatusTooManyRequests, "rejected_429"},
		{http.StatusGatewayTimeout, "timeout_504"},
		{http.StatusBadRequest, "error"},
		{http.StatusRequestEntityTooLarge, "error"},
		{http.StatusBadGateway, "error"},
		{http.StatusServiceUnavailable, "error"},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("HTTP_%d", tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":{"code":"status_%d"}}`, tc.status)
			}))
			defer srv.Close()

			res := runOne(srv.Client(), srv.URL, "test-model", 0, 0, "uniform", "hi", false, 5, 0, 0, 0, "")
			if res.Outcome != tc.wantOutcome {
				t.Fatalf("HTTP %d: Outcome = %q, want %q", tc.status, res.Outcome, tc.wantOutcome)
			}
			if res.StatusCode != tc.status {
				t.Fatalf("HTTP %d: StatusCode = %d, want %d", tc.status, res.StatusCode, tc.status)
			}
		})
	}
}

func TestRunOpenLoopPacingDecoupledFromLatency(t *testing.T) {
	const (
		nReq        = 8
		rate        = 40.0 // 25ms spacing -> total launch window ~175ms
		reqDuration = 120 * time.Millisecond
	)
	jobs := make([]benchJob, nReq)
	for i := range jobs {
		jobs[i] = benchJob{idx: i, tier: "uniform"}
	}

	var mu sync.Mutex
	launchTimes := make([]time.Duration, nReq)
	t0 := time.Now()

	results, stats := runOpenLoop(jobs, rate, "constant", 42, 64, func(j benchJob) Result {
		mu.Lock()
		launchTimes[j.idx] = time.Since(t0)
		mu.Unlock()
		time.Sleep(reqDuration)
		return Result{Index: j.idx, Outcome: "completed", Chunks: 4}
	})

	totalElapsed := time.Since(t0)
	if len(results) != nReq {
		t.Fatalf("len(results) = %d, want %d", len(results), nReq)
	}
	if stats.ThrottledDispatches != 0 {
		t.Fatalf("unexpected semaphore throttling with maxInflight=64: throttled=%d", stats.ThrottledDispatches)
	}
	for i, r := range results {
		if r.Outcome != "completed" || r.Index != i {
			t.Fatalf("result[%d] = %+v, unexpected", i, r)
		}
	}

	// In closed-loop concurrency=1 this would take 8*120ms = 960ms;
	// in open-loop at 40 rps, last request launches at ~175ms and finishes by ~300ms.
	lastLaunch := launchTimes[nReq-1]
	if lastLaunch < 140*time.Millisecond {
		t.Fatalf("last launch too early (%v), expected >= 140ms for 40 rps over %d requests", lastLaunch, nReq)
	}
	if totalElapsed > 650*time.Millisecond {
		t.Fatalf("total elapsed too slow (%v), open-loop arrivals appear coupled to response latency", totalElapsed)
	}

	// Verify deterministic seeded poisson offsets are reproducible and monotonic.
	p1 := buildOpenLoopOffsets(10, 20.0, "poisson", 42)
	p2 := buildOpenLoopOffsets(10, 20.0, "poisson", 42)
	for i := range p1 {
		if p1[i] != p2[i] {
			t.Fatalf("poisson offsets not deterministic at %d: %v vs %v", i, p1[i], p2[i])
		}
		if i > 0 && p1[i] < p1[i-1] {
			t.Fatalf("poisson offsets not monotonic at %d: %v < %v", i, p1[i], p1[i-1])
		}
	}
}

func TestRunOpenLoopPoissonAndSemaphoreThrottling(t *testing.T) {
	t.Run("poisson arrival executes all jobs without race", func(t *testing.T) {
		const nReq = 10
		jobs := make([]benchJob, nReq)
		for i := range jobs {
			jobs[i] = benchJob{idx: i, tier: "uniform"}
		}
		var completed atomic.Int32
		results, stats := runOpenLoop(jobs, 200.0, "poisson", 99, 0, func(j benchJob) Result {
			time.Sleep(10 * time.Millisecond)
			completed.Add(1)
			return Result{Index: j.idx, Outcome: "completed", Chunks: 2}
		})
		if int(completed.Load()) != nReq || len(results) != nReq {
			t.Fatalf("completed=%d len=%d, want %d", completed.Load(), len(results), nReq)
		}
		if stats.ThrottledDispatches != 0 {
			t.Fatalf("maxInflight=0 must not report throttled dispatches, got %d", stats.ThrottledDispatches)
		}
	})

	t.Run("detects max-inflight semaphore throttling and records schedule lag", func(t *testing.T) {
		const nReq = 6
		jobs := make([]benchJob, nReq)
		for i := range jobs {
			jobs[i] = benchJob{idx: i, tier: "uniform"}
		}
		// Target spacing = 4ms, each job takes 25ms, maxInflight = 1 -> dispatches 1..5 must stall.
		results, stats := runOpenLoop(jobs, 250.0, "constant", 42, 1, func(j benchJob) Result {
			time.Sleep(25 * time.Millisecond)
			return Result{Index: j.idx, Outcome: "completed", Chunks: 1}
		})
		if len(results) != nReq {
			t.Fatalf("len(results) = %d, want %d", len(results), nReq)
		}
		if stats.ThrottledDispatches < 3 {
			t.Fatalf("expected >= 3 throttled dispatches with maxInflight=1, got %d", stats.ThrottledDispatches)
		}
		if stats.MaxScheduleLagMs < 15.0 {
			t.Fatalf("expected MaxScheduleLagMs >= 15ms under throttling, got %.2f", stats.MaxScheduleLagMs)
		}
	})
}

func TestAggregateResultsZeroChunkTTFTGuard(t *testing.T) {
	results := []Result{
		{Index: 0, Tier: "short", Outcome: "completed", Chunks: 0, TTFTMs: 0, E2EMs: 12.0},
		{Index: 1, Tier: "short", Outcome: "completed", Chunks: 4, TTFTMs: 50.0, TPOTMs: 10.0, E2EMs: 90.0},
		{Index: 2, Tier: "long", Outcome: "completed", Chunks: 0, TTFTMs: 0, E2EMs: 20.0},
		{Index: 3, Tier: "long", Outcome: "completed", Chunks: 8, TTFTMs: 300.0, TPOTMs: 20.0, E2EMs: 450.0},
		{Index: 4, Tier: "uniform", Outcome: "canceled", Chunks: 2, TTFTMs: 40.0, E2EMs: 60.0},
		{Index: 5, Tier: "uniform", Outcome: "rejected_429", E2EMs: 1.5},
		{Index: 6, Tier: "uniform", Outcome: "timeout_504", E2EMs: 800.0},
		{Index: 7, Tier: "uniform", Outcome: "error", E2EMs: 5.0},
	}

	agg := aggregateResults(results)
	if agg.Completed != 4 || agg.Canceled != 1 || agg.Rejected429 != 1 || agg.Timeout504 != 1 || agg.Errors != 1 {
		t.Fatalf("unexpected outcome counts: %+v", agg)
	}
	if len(agg.E2ECompleted) != 4 {
		t.Fatalf("len(E2ECompleted) = %d, want 4", len(agg.E2ECompleted))
	}
	if len(agg.TTFTAll) != 2 {
		t.Fatalf("len(TTFTAll) = %d, want 2 (0-chunk streams must not pollute TTFT): %v", len(agg.TTFTAll), agg.TTFTAll)
	}
	if len(agg.TTFTShort) != 1 || agg.TTFTShort[0] != 50.0 {
		t.Fatalf("TTFTShort = %v, want [50.0]", agg.TTFTShort)
	}
	if len(agg.TTFTLong) != 1 || agg.TTFTLong[0] != 300.0 {
		t.Fatalf("TTFTLong = %v, want [300.0]", agg.TTFTLong)
	}
	if percentile(agg.TTFTAll, 0.50) != 50.0 {
		t.Fatalf("P50 TTFT polluted by 0-chunk stream: got %.2f, want 50.0", percentile(agg.TTFTAll, 0.50))
	}
}

func TestValidateConfig(t *testing.T) {
	base := func() benchConfig {
		return benchConfig{
			Concurrency: 8,
			Rate:        0,
			Arrival:     "constant",
			MaxInflight: 256,
			TotalReqs:   40,
			Workload:    "uniform",
			CancelRate:  0,
			CancelAfter: 10,
			TTFTMs:      100,
			IntervalMs:  20,
			Tokens:      40,
		}
	}

	// Valid configs.
	for name, mut := range map[string]func(*benchConfig){
		"default closed loop": func(c *benchConfig) {},
		"open loop constant":  func(c *benchConfig) { c.Rate = 14.0; c.Arrival = "constant" },
		"open loop poisson":   func(c *benchConfig) { c.Rate = 10.5; c.Arrival = "poisson"; c.MaxInflight = 0 },
		"mixed with cancel": func(c *benchConfig) {
			c.Workload = "mixed"
			c.CancelRate = 0.5
			c.CancelAfter = 1
			c.RespectCancel = "true"
		},
	} {
		t.Run("valid/"+name, func(t *testing.T) {
			cfg := base()
			mut(&cfg)
			if err := validateConfig(cfg); err != nil {
				t.Fatalf("expected valid config, got error: %v", err)
			}
		})
	}

	// Invalid configs.
	for name, mut := range map[string]func(*benchConfig){
		"zero total requests":     func(c *benchConfig) { c.TotalReqs = 0 },
		"negative total requests": func(c *benchConfig) { c.TotalReqs = -1 },
		"zero concurrency":        func(c *benchConfig) { c.Concurrency = 0 },
		"negative rate":           func(c *benchConfig) { c.Rate = -1.0 },
		"NaN rate":                func(c *benchConfig) { c.Rate = math.NaN() },
		"Inf rate":                func(c *benchConfig) { c.Rate = math.Inf(1) },
		"tiny rate overflow":      func(c *benchConfig) { c.Rate = 1e-15 },
		"invalid arrival":         func(c *benchConfig) { c.Arrival = "burst" },
		"negative max-inflight":   func(c *benchConfig) { c.MaxInflight = -1 },
		"negative cancel-rate":    func(c *benchConfig) { c.CancelRate = -0.01 },
		"cancel-rate > 1":         func(c *benchConfig) { c.CancelRate = 1.01 },
		"NaN cancel-rate":         func(c *benchConfig) { c.CancelRate = math.NaN() },
		"cancel-after 0 w/ rate":  func(c *benchConfig) { c.CancelRate = 0.2; c.CancelAfter = 0 },
		"invalid workload":        func(c *benchConfig) { c.Workload = "skewed" },
		"negative ttft":           func(c *benchConfig) { c.TTFTMs = -5 },
		"negative interval":       func(c *benchConfig) { c.IntervalMs = -1 },
		"negative tokens":         func(c *benchConfig) { c.Tokens = -1 },
		"negative max-tokens":     func(c *benchConfig) { c.MaxTokens = -1 },
		"invalid respect-cancel":  func(c *benchConfig) { c.RespectCancel = "yes" },
	} {
		t.Run("invalid/"+name, func(t *testing.T) {
			cfg := base()
			mut(&cfg)
			if err := validateConfig(cfg); err == nil {
				t.Fatalf("expected validation error for %s, got nil", name)
			}
		})
	}

	// Defensive check: tiny rate passed directly to buildOpenLoopOffsets never wraps negative.
	offs := buildOpenLoopOffsets(4, 1e-15, "constant", 42)
	for i, d := range offs {
		if d < 0 {
			t.Fatalf("offset[%d] wrapped negative: %v", i, d)
		}
	}
}
