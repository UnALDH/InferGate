package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Result struct {
	Index      int
	Tier       string // uniform | short | long
	StatusCode int
	Outcome    string // completed | canceled | rejected_429 | timeout_504 | error
	TTFTMs     float64
	TPOTMs     float64
	E2EMs      float64
	Chunks     int
	CanceledAt int
}

type openLoopStats struct {
	ThrottledDispatches int
	MaxScheduleLagMs    float64
}

type benchConfig struct {
	Concurrency   int
	Rate          float64
	Arrival       string
	MaxInflight   int
	TotalReqs     int
	Workload      string
	CancelRate    float64
	CancelAfter   int
	TTFTMs        int
	IntervalMs    int
	Tokens        int
	MaxTokens     int
	RespectCancel string
}

const maxSafeOpenLoopDurationSec = float64(math.MaxInt64/int64(time.Second)) / 100.0

func validateConfig(cfg benchConfig) error {
	if cfg.TotalReqs <= 0 {
		return fmt.Errorf("-total-requests must be > 0 (got %d)", cfg.TotalReqs)
	}
	if cfg.Concurrency <= 0 {
		return fmt.Errorf("-concurrency must be > 0 (got %d)", cfg.Concurrency)
	}
	if math.IsNaN(cfg.Rate) || math.IsInf(cfg.Rate, 0) || cfg.Rate < 0 {
		return fmt.Errorf("-rate must be a finite number >= 0 (got %v)", cfg.Rate)
	}
	if cfg.Rate > 0 {
		if math.IsInf(1.0/cfg.Rate, 0) || float64(cfg.TotalReqs)/cfg.Rate > maxSafeOpenLoopDurationSec {
			return fmt.Errorf("-rate (%g) is too small for -total-requests=%d (schedule duration overflow)", cfg.Rate, cfg.TotalReqs)
		}
	}
	if cfg.Arrival != "constant" && cfg.Arrival != "poisson" {
		return fmt.Errorf("-arrival must be \"constant\" or \"poisson\" (got %q)", cfg.Arrival)
	}
	if cfg.MaxInflight < 0 {
		return fmt.Errorf("-max-inflight must be >= 0 (got %d)", cfg.MaxInflight)
	}
	if cfg.Workload != "uniform" && cfg.Workload != "mixed" {
		return fmt.Errorf("-workload must be \"uniform\" or \"mixed\" (got %q)", cfg.Workload)
	}
	if math.IsNaN(cfg.CancelRate) || math.IsInf(cfg.CancelRate, 0) || cfg.CancelRate < 0 || cfg.CancelRate > 1 {
		return fmt.Errorf("-cancel-rate must be in [0, 1] (got %v)", cfg.CancelRate)
	}
	if cfg.CancelAfter < 0 || (cfg.CancelRate > 0 && cfg.CancelAfter < 1) {
		return fmt.Errorf("-cancel-after-chunks must be >= 1 when -cancel-rate > 0 (got %d)", cfg.CancelAfter)
	}
	if cfg.TTFTMs < 0 {
		return fmt.Errorf("-ttft-ms must be >= 0 (got %d)", cfg.TTFTMs)
	}
	if cfg.IntervalMs < 0 {
		return fmt.Errorf("-token-interval-ms must be >= 0 (got %d)", cfg.IntervalMs)
	}
	if cfg.Tokens < 0 {
		return fmt.Errorf("-tokens must be >= 0 (got %d)", cfg.Tokens)
	}
	if cfg.MaxTokens < 0 {
		return fmt.Errorf("-max-tokens must be >= 0 (got %d)", cfg.MaxTokens)
	}
	if cfg.RespectCancel != "" && cfg.RespectCancel != "true" && cfg.RespectCancel != "false" {
		return fmt.Errorf("-respect-cancel must be \"\", \"true\", or \"false\" (got %q)", cfg.RespectCancel)
	}
	return nil
}

func secondsToDurationClamped(sec float64) time.Duration {
	if math.IsNaN(sec) || sec <= 0 {
		return 0
	}
	ns := sec * float64(time.Second)
	if math.IsInf(ns, 1) || ns >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ns)
}

type MockStats struct {
	ActiveSlots       int64 `json:"active_slots"`
	MaxSlots          int   `json:"max_slots"`
	CompletedRequests int64 `json:"completed_requests"`
	CanceledRequests  int64 `json:"canceled_requests"`
	FailedRequests    int64 `json:"failed_requests"`
	GeneratedTokens   int64 `json:"generated_tokens"`
	WastedTokens      int64 `json:"wasted_tokens"`
	SavedTokens       int64 `json:"saved_tokens"`
}

type benchJob struct {
	idx         int
	tier        string
	prompt      string
	willCancel  bool
	reqTTFTMs   int
	reqInterval int
	reqTokens   int
}

func fetchMockStats(mockURL string) *MockStats {
	if mockURL == "" {
		return nil
	}
	resp, err := http.Get(strings.TrimRight(mockURL, "/") + "/stats")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var st MockStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil
	}
	return &st
}

func resetMockStats(mockURL string) {
	if mockURL == "" {
		return
	}
	resp, err := http.Post(strings.TrimRight(mockURL, "/")+"/stats/reset", "application/json", nil)
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}

// percentile computes the nearest-rank percentile (ceil(p*n)-1, clamped to [0, n-1])
// so small samples do not truncate away tail outliers.
func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	sort.Float64s(cp)
	if p <= 0 {
		return cp[0]
	}
	if p >= 1 {
		return cp[len(cp)-1]
	}
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func makePromptText(approxTokens int) string {
	unit := "explain concurrency safety and bounded queue design "
	targetBytes := approxTokens * 4
	reps := targetBytes / len(unit)
	if reps < 1 {
		reps = 1
	}
	return strings.Repeat(unit, reps)
}

// buildOpenLoopOffsets returns deterministic target launch offsets for each request
// in open-loop mode. arrival="constant" spaces arrivals evenly at 1/rate;
// arrival="poisson" draws seeded exponential inter-arrival times with mean 1/rate.
func buildOpenLoopOffsets(n int, rate float64, arrival string, seed int64) []time.Duration {
	offsets := make([]time.Duration, n)
	if n <= 1 || rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return offsets
	}
	if arrival == "poisson" {
		rng := rand.New(rand.NewSource(seed ^ 0x5f3759df))
		var acc float64
		for i := 1; i < n; i++ {
			acc += rng.ExpFloat64() / rate
			offsets[i] = secondsToDurationClamped(acc)
		}
		return offsets
	}
	// Default: constant deterministic spacing.
	for i := 1; i < n; i++ {
		offsets[i] = secondsToDurationClamped(float64(i) / rate)
	}
	return offsets
}

// runOpenLoop dispatches jobs on an open-loop schedule independent of response latency.
// maxInflight > 0 caps simultaneously live goroutines as a safety guard; when saturated,
// throttling and schedule lag are recorded so coordinated omission is never silent.
func runOpenLoop(jobs []benchJob, rate float64, arrival string, seed int64, maxInflight int, execFn func(benchJob) Result) ([]Result, openLoopStats) {
	results := make([]Result, len(jobs))
	var stats openLoopStats
	if len(jobs) == 0 {
		return results, stats
	}
	offsets := buildOpenLoopOffsets(len(jobs), rate, arrival, seed)
	var sem chan struct{}
	if maxInflight > 0 {
		sem = make(chan struct{}, maxInflight)
	}

	start := time.Now()
	var wg sync.WaitGroup
	for i, j := range jobs {
		target := start.Add(offsets[i])
		if now := time.Now(); target.After(now) {
			timer := time.NewTimer(target.Sub(now))
			<-timer.C
		}
		if sem != nil {
			select {
			case sem <- struct{}{}:
			default:
				stats.ThrottledDispatches++
				sem <- struct{}{}
			}
		}
		if lag := time.Since(target); lag > 0 {
			lagMs := float64(lag.Microseconds()) / 1000.0
			if lagMs > stats.MaxScheduleLagMs {
				stats.MaxScheduleLagMs = lagMs
			}
		}
		wg.Add(1)
		go func(job benchJob) {
			defer wg.Done()
			if sem != nil {
				defer func() { <-sem }()
			}
			results[job.idx] = execFn(job)
		}(j)
	}
	wg.Wait()
	return results, stats
}

type aggregatedStats struct {
	Completed    int
	Canceled     int
	Rejected429  int
	Timeout504   int
	Errors       int
	TotalChunks  int
	TTFTAll      []float64
	TTFTShort    []float64
	TTFTLong     []float64
	TPOTAll      []float64
	E2ECompleted []float64
}

func aggregateResults(results []Result) aggregatedStats {
	var agg aggregatedStats
	for _, r := range results {
		switch r.Outcome {
		case "completed":
			agg.Completed++
			agg.TotalChunks += r.Chunks
			agg.E2ECompleted = append(agg.E2ECompleted, r.E2EMs)
			if r.Chunks > 0 {
				agg.TTFTAll = append(agg.TTFTAll, r.TTFTMs)
				if r.Tier == "short" {
					agg.TTFTShort = append(agg.TTFTShort, r.TTFTMs)
				} else if r.Tier == "long" {
					agg.TTFTLong = append(agg.TTFTLong, r.TTFTMs)
				}
			}
			if r.TPOTMs > 0 {
				agg.TPOTAll = append(agg.TPOTAll, r.TPOTMs)
			}
		case "canceled":
			agg.Canceled++
		case "rejected_429":
			agg.Rejected429++
		case "timeout_504":
			agg.Timeout504++
		default:
			agg.Errors++
		}
	}
	return agg
}

func runClosedLoop(jobs []benchJob, concurrency int, execFn func(benchJob) Result) []Result {
	if concurrency < 1 {
		concurrency = 1
	}
	jobCh := make(chan benchJob, len(jobs))
	for _, j := range jobs {
		jobCh <- j
	}
	close(jobCh)

	results := make([]Result, len(jobs))
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobCh {
				results[j.idx] = execFn(j)
			}
		}()
	}
	wg.Wait()
	return results
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080/v1/chat/completions", "gateway chat completions URL")
	mockURL := flag.String("mock-url", "", "optional mock-backend base URL for /stats & /stats/reset")
	label := flag.String("label", "run", "experiment label")
	concurrency := flag.Int("concurrency", 8, "concurrent worker goroutines (closed-loop mode when -rate=0)")
	rate := flag.Float64("rate", 0, "open-loop arrival rate in req/s (>0 enables open-loop mode, 0 keeps closed-loop)")
	arrival := flag.String("arrival", "constant", "open-loop arrival pattern: constant or poisson")
	maxInflight := flag.Int("max-inflight", 256, "safety cap on concurrent in-flight requests in open-loop mode (0 = unlimited)")
	totalReqs := flag.Int("total-requests", 40, "total requests to issue")
	seed := flag.Int64("seed", 42, "deterministic RNG seed")
	workload := flag.String("workload", "uniform", "uniform or mixed (80% short + 20% long prompts)")
	cancelRate := flag.Float64("cancel-rate", 0.0, "fraction of requests canceled mid-stream (0.0~1.0)")
	cancelAfter := flag.Int("cancel-after-chunks", 10, "cancel after receiving N SSE data chunks")
	ttftMs := flag.Int("ttft-ms", 120, "uniform mock TTFT ms (0 to keep server default)")
	intervalMs := flag.Int("token-interval-ms", 20, "uniform mock token interval ms (0 to keep server default)")
	tokens := flag.Int("tokens", 40, "uniform mock tokens (0 to keep server default)")
	respectCancel := flag.String("respect-cancel", "", "optional X-Mock-Respect-Cancel header override (true|false)")
	model := flag.String("model", "mock", "model field in JSON payload")
	maxTokens := flag.Int("max-tokens", 0, "optional max_tokens field in JSON payload (0 to omit)")
	promptFlag := flag.String("prompt", "", "optional custom prompt for uniform workload")
	outCSV := flag.String("out-csv", "", "path to write per-request CSV")
	outMD := flag.String("out-md", "", "path to append/write markdown summary")
	flag.Parse()

	cfg := benchConfig{
		Concurrency:   *concurrency,
		Rate:          *rate,
		Arrival:       *arrival,
		MaxInflight:   *maxInflight,
		TotalReqs:     *totalReqs,
		Workload:      *workload,
		CancelRate:    *cancelRate,
		CancelAfter:   *cancelAfter,
		TTFTMs:        *ttftMs,
		IntervalMs:    *intervalMs,
		Tokens:        *tokens,
		MaxTokens:     *maxTokens,
		RespectCancel: *respectCancel,
	}
	if err := validateConfig(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "invalid arguments: %v\n", err)
		os.Exit(2)
	}

	resetMockStats(*mockURL)

	rng := rand.New(rand.NewSource(*seed))
	jobs := make([]benchJob, *totalReqs)
	defaultPrompt := "Hello, please write a short technical explanation."
	if *promptFlag != "" {
		defaultPrompt = *promptFlag
	}
	for i := 0; i < *totalReqs; i++ {
		j := benchJob{
			idx:         i,
			tier:        "uniform",
			prompt:      defaultPrompt,
			willCancel:  rng.Float64() < *cancelRate,
			reqTTFTMs:   *ttftMs,
			reqInterval: *intervalMs,
			reqTokens:   *tokens,
		}
		if *workload == "mixed" {
			// Prompt-length-derived mock latency so Virtual-Deadline's token heuristic matches backend prefill time.
			if rng.Float64() < 0.80 {
				j.tier = "short"
				j.prompt = makePromptText(64) // ~64 est tokens -> fast tier (+0ms)
				j.reqTTFTMs = 64              // proportional to prompt tokens (1ms/tok)
				j.reqInterval = 12
				j.reqTokens = 16
			} else {
				j.tier = "long"
				j.prompt = makePromptText(1400) // ~1400 est tokens -> heavy tier (+3500ms)
				j.reqTTFTMs = 560               // realistic heavier prefill
				j.reqInterval = 18
				j.reqTokens = 90
			}
		}
		jobs[i] = j
	}

	poolSize := 256
	if *maxInflight > poolSize {
		poolSize = *maxInflight
	}
	if *concurrency > poolSize {
		poolSize = *concurrency
	}
	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        poolSize,
			MaxIdleConnsPerHost: poolSize,
		},
	}

	execFn := func(j benchJob) Result {
		return runOne(client, *url, *model, *maxTokens, j.idx, j.tier, j.prompt, j.willCancel, *cancelAfter, j.reqTTFTMs, j.reqInterval, j.reqTokens, *respectCancel)
	}

	startAll := time.Now()
	var results []Result
	var olStats openLoopStats
	if *rate > 0 {
		results, olStats = runOpenLoop(jobs, *rate, *arrival, *seed, *maxInflight, execFn)
		if olStats.ThrottledDispatches > 0 {
			fmt.Fprintf(
				os.Stderr,
				"WARNING: open-loop pacing throttled by -max-inflight=%d on %d/%d dispatches (max_schedule_lag=%.1fms); results may exhibit coordinated omission\n",
				*maxInflight, olStats.ThrottledDispatches, len(jobs), olStats.MaxScheduleLagMs,
			)
		}
	} else {
		results = runClosedLoop(jobs, *concurrency, execFn)
	}
	elapsed := time.Since(startAll)

	// Wait briefly if mock-backend with respect_cancel=false is still draining wasted tokens.
	if *mockURL != "" {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			if st := fetchMockStats(*mockURL); st != nil && st.ActiveSlots == 0 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	mstats := fetchMockStats(*mockURL)

	agg := aggregateResults(results)

	goodputRPS := float64(agg.Completed) / elapsed.Seconds()
	goodputTPS := float64(agg.TotalChunks) / elapsed.Seconds()
	summary := fmt.Sprintf(
		"| %s | %.2fs | %d/%d/%d/%d/%d | %.2f | %.1f | %.1f | %.1f | %.1f | %.1f | %.1f |",
		*label, elapsed.Seconds(), agg.Completed, agg.Canceled, agg.Rejected429, agg.Timeout504, agg.Errors,
		goodputRPS, goodputTPS,
		percentile(agg.TTFTAll, 0.50), percentile(agg.TTFTAll, 0.95), percentile(agg.TTFTAll, 0.99),
		percentile(agg.TPOTAll, 0.50), percentile(agg.E2ECompleted, 0.95),
	)
	fmt.Println("| Label | Wall | OK/Cxl/429/504/Err | Goodput(req/s) | Goodput(tok/s) | TTFT P50(ms) | TTFT P95(ms) | TTFT P99(ms) | TPOT P50(ms) | E2E P95(ms) |")
	fmt.Println("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
	fmt.Println(summary)
	if *rate > 0 {
		fmt.Printf("OpenLoop -> rate=%.2f arrival=%s max_inflight=%d throttled=%d max_schedule_lag=%.1fms\n",
			*rate, *arrival, *maxInflight, olStats.ThrottledDispatches, olStats.MaxScheduleLagMs)
	}
	if len(agg.TTFTShort) > 0 || len(agg.TTFTLong) > 0 {
		fmt.Printf("Mixed Tiers -> short(n=%d): TTFT P50=%.1fms P95=%.1fms P99=%.1fms | long(n=%d): TTFT P50=%.1fms P95=%.1fms max=%.1fms\n",
			len(agg.TTFTShort), percentile(agg.TTFTShort, 0.50), percentile(agg.TTFTShort, 0.95), percentile(agg.TTFTShort, 0.99),
			len(agg.TTFTLong), percentile(agg.TTFTLong, 0.50), percentile(agg.TTFTLong, 0.95), percentile(agg.TTFTLong, 1.0))
	}
	if mstats != nil {
		fmt.Printf("MockStats -> completed=%d canceled=%d generated=%d saved=%d wasted=%d\n",
			mstats.CompletedRequests, mstats.CanceledRequests, mstats.GeneratedTokens, mstats.SavedTokens, mstats.WastedTokens)
	}

	if *outCSV != "" {
		if err := os.MkdirAll(filepath.Dir(*outCSV), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create csv dir: %v\n", err)
			os.Exit(1)
		}
		f, err := os.Create(*outCSV)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create csv: %v\n", err)
			os.Exit(1)
		}
		cw := csv.NewWriter(f)
		if err := cw.Write([]string{"index", "tier", "status_code", "outcome", "ttft_ms", "tpot_ms", "e2e_ms", "chunks"}); err != nil {
			_ = f.Close()
			fmt.Fprintf(os.Stderr, "write csv header: %v\n", err)
			os.Exit(1)
		}
		for _, r := range results {
			if err := cw.Write([]string{
				strconv.Itoa(r.Index), r.Tier, strconv.Itoa(r.StatusCode), r.Outcome,
				fmt.Sprintf("%.2f", r.TTFTMs), fmt.Sprintf("%.2f", r.TPOTMs), fmt.Sprintf("%.2f", r.E2EMs),
				strconv.Itoa(r.Chunks),
			}); err != nil {
				_ = f.Close()
				fmt.Fprintf(os.Stderr, "write csv row: %v\n", err)
				os.Exit(1)
			}
		}
		cw.Flush()
		if err := cw.Error(); err != nil {
			_ = f.Close()
			fmt.Fprintf(os.Stderr, "flush csv: %v\n", err)
			os.Exit(1)
		}
		if err := f.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close csv: %v\n", err)
			os.Exit(1)
		}
	}

	if *outMD != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create md dir: %v\n", err)
			os.Exit(1)
		}
		f, err := os.OpenFile(*outMD, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "open md: %v\n", err)
			os.Exit(1)
		}
		var writeErr error
		writeMD := func(format string, args ...any) {
			if writeErr != nil {
				return
			}
			_, writeErr = fmt.Fprintf(f, format, args...)
		}
		writeMD("%s\n", summary)
		if *rate > 0 {
			writeMD("  - `%s` open_loop: rate=%.2f arrival=%s max_inflight=%d throttled=%d max_schedule_lag_ms=%.1f\n",
				*label, *rate, *arrival, *maxInflight, olStats.ThrottledDispatches, olStats.MaxScheduleLagMs)
		}
		if len(agg.TTFTShort) > 0 || len(agg.TTFTLong) > 0 {
			writeMD("  - `%s` mixed: short(n=%d) TTFT P50=%.1f / P95=%.1f / P99=%.1f ms; long(n=%d) TTFT P50=%.1f / P95=%.1f / max=%.1f ms\n",
				*label, len(agg.TTFTShort), percentile(agg.TTFTShort, 0.50), percentile(agg.TTFTShort, 0.95), percentile(agg.TTFTShort, 0.99),
				len(agg.TTFTLong), percentile(agg.TTFTLong, 0.50), percentile(agg.TTFTLong, 0.95), percentile(agg.TTFTLong, 1.0))
		}
		if mstats != nil {
			writeMD("  - `%s` mock_stats: saved_tokens=%d wasted_tokens=%d generated_tokens=%d canceled=%d\n",
				*label, mstats.SavedTokens, mstats.WastedTokens, mstats.GeneratedTokens, mstats.CanceledRequests)
		}
		closeErr := f.Close()
		if writeErr != nil {
			fmt.Fprintf(os.Stderr, "write md: %v\n", writeErr)
			os.Exit(1)
		}
		if closeErr != nil {
			fmt.Fprintf(os.Stderr, "close md: %v\n", closeErr)
			os.Exit(1)
		}
	}
}

func isNonNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 &&
		!bytes.Equal(trimmed, []byte("null")) &&
		!bytes.Equal(trimmed, []byte("false")) &&
		!bytes.Equal(trimmed, []byte(`""`))
}

func hasNonEmptyToolCalls(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var calls []json.RawMessage
	if err := json.Unmarshal(trimmed, &calls); err != nil {
		return false
	}
	return len(calls) > 0
}

func runOne(client *http.Client, url, model string, maxTokens int, idx int, tier, prompt string, willCancel bool, cancelAfter, ttftMs, intervalMs, tokens int, respectCancel string) Result {
	res := Result{Index: idx, Tier: tier}
	bodyMap := map[string]any{
		"model":    model,
		"stream":   true,
		"messages": []map[string]string{{"role": "user", "content": prompt}},
	}
	if maxTokens > 0 {
		bodyMap["max_tokens"] = maxTokens
	}
	payload, _ := json.Marshal(bodyMap)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		res.Outcome = "error"
		return res
	}
	req.Header.Set("Content-Type", "application/json")
	if ttftMs > 0 {
		req.Header.Set("X-Mock-TTFT-Ms", strconv.Itoa(ttftMs))
	}
	if intervalMs > 0 {
		req.Header.Set("X-Mock-Token-Interval-Ms", strconv.Itoa(intervalMs))
	}
	if tokens > 0 {
		req.Header.Set("X-Mock-Tokens", strconv.Itoa(tokens))
	}
	if respectCancel != "" {
		req.Header.Set("X-Mock-Respect-Cancel", respectCancel)
	}

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		res.Outcome = "error"
		res.E2EMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res
	}
	defer resp.Body.Close()
	res.StatusCode = resp.StatusCode

	if resp.StatusCode == http.StatusTooManyRequests {
		_, _ = io.Copy(io.Discard, resp.Body)
		res.Outcome = "rejected_429"
		res.E2EMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res
	}
	if resp.StatusCode == http.StatusGatewayTimeout {
		_, _ = io.Copy(io.Discard, resp.Body)
		res.Outcome = "timeout_504"
		res.E2EMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		res.Outcome = "error"
		res.E2EMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res
	}

	br := bufio.NewReaderSize(resp.Body, 256<<10)
	var firstToken, lastToken time.Time
	sawError := false
	sawDone := false
	hadReadErr := false
	currentEvent := ""
	for {
		line, readErr := br.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				currentEvent = ""
			} else if strings.HasPrefix(trimmed, "event:") {
				currentEvent = strings.TrimSpace(trimmed[len("event:"):])
				if currentEvent == "error" {
					sawError = true
				}
			} else if strings.HasPrefix(trimmed, "data:") {
				dataPayload := strings.TrimSpace(trimmed[len("data:"):])
				if dataPayload == "[DONE]" {
					sawDone = true
				} else if currentEvent == "error" {
					sawError = true
				} else if len(dataPayload) > 0 && dataPayload[0] == '{' {
					var chunk struct {
						Error   json.RawMessage `json:"error"`
						Choices []struct {
							Delta struct {
								Content          string          `json:"content"`
								ReasoningContent string          `json:"reasoning_content"`
								ToolCalls        json.RawMessage `json:"tool_calls"`
							} `json:"delta"`
						} `json:"choices"`
					}
					if json.Unmarshal([]byte(dataPayload), &chunk) == nil {
						if isNonNullJSON(chunk.Error) {
							sawError = true
						} else {
							hasToken := false
							for _, ch := range chunk.Choices {
								if ch.Delta.Content != "" ||
									ch.Delta.ReasoningContent != "" ||
									hasNonEmptyToolCalls(ch.Delta.ToolCalls) {
									hasToken = true
									break
								}
							}
							if hasToken {
								now := time.Now()
								if firstToken.IsZero() {
									firstToken = now
									res.TTFTMs = float64(firstToken.Sub(start).Microseconds()) / 1000.0
								}
								lastToken = now
								res.Chunks++
								if willCancel && res.Chunks >= cancelAfter {
									res.CanceledAt = res.Chunks
									res.Outcome = "canceled"
									res.E2EMs = float64(time.Since(start).Microseconds()) / 1000.0
									cancel()
									return res
								}
							}
						}
					}
				}
			}
		}
		if readErr != nil {
			if readErr != io.EOF {
				hadReadErr = true
			}
			break
		}
	}

	end := time.Now()
	res.E2EMs = float64(end.Sub(start).Microseconds()) / 1000.0
	if sawError || hadReadErr || !sawDone {
		res.Outcome = "error"
		return res
	}
	res.Outcome = "completed"
	if res.Chunks > 1 && !firstToken.IsZero() && !lastToken.IsZero() {
		res.TPOTMs = (float64(lastToken.Sub(firstToken).Microseconds()) / 1000.0) / float64(res.Chunks-1)
	}
	return res
}
