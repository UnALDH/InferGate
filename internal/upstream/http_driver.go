package upstream

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/metrics"
	"github.com/UnALDH/InferGate/internal/ratelimit"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

const (
	statusClientClosedRequest = 499
	maxPriorityAbs            = 5
	sseReaderBufSize          = 64 << 10 // 64 KiB pooled reader buffer
	maxSSELineBytes           = 1 << 20  // 1 MiB hard cap per SSE line
	maxNonStreamRespBytes     = 32 << 20 // 32 MiB hard cap for non-streaming chat responses
	maxErrorPassthroughBytes  = 8 << 20  // 8 MiB hard cap for /v1/models and >=400 passthrough
	modelsRequestTimeout      = 10 * time.Second
)

var (
	errSSELineTooLong        = errors.New("upstream SSE line exceeds 1MiB limit")
	errNonStreamRespTooLarge = errors.New("upstream non-streaming response exceeds size limit")
)

var sseReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, sseReaderBufSize)
	},
}

type healthState int32

const (
	healthClosed healthState = iota
	healthOpen
	healthHalfOpen
)

func (h healthState) String() string {
	switch h {
	case healthClosed:
		return "closed"
	case healthOpen:
		return "open"
	case healthHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

type HTTPDriver struct {
	baseURL             string
	healthPath          string
	policy              string
	propagateCancel     bool
	apiKey              string
	forwardMockHeaders  bool
	trustPriorityHeader bool
	timeouts            config.TimeoutsConfig
	sched               *scheduler.Scheduler
	limiter             *ratelimit.Limiter
	registry            *lifecycle.ActiveRequestRegistry
	metrics             *metrics.Metrics
	client              *http.Client

	upstreamBaseCtx   context.Context
	cancelAllUpstream context.CancelFunc
	shuttingDown      atomic.Bool

	healthMu           sync.Mutex
	healthState        healthState
	halfOpenInFlight   bool
	halfOpenGen        uint64
	consecFailures     int
	unhealthyThreshold int
	halfOpenAfter      time.Duration
	openedAt           time.Time
	upstreamHealthy    atomic.Bool

	modelsTimeout      time.Duration
	nonStreamRespLimit int64
	passthroughLimit   int64

	gaugeMu    sync.Mutex
	onFinalize func(*lifecycle.RequestContext)
}

type DriverOption func(*HTTPDriver)

func WithScheduler(s *scheduler.Scheduler) DriverOption {
	return func(d *HTTPDriver) { d.sched = s }
}

func WithRateLimiter(l *ratelimit.Limiter) DriverOption {
	return func(d *HTTPDriver) { d.limiter = l }
}

func WithPolicy(policy string) DriverOption {
	return func(d *HTTPDriver) { d.policy = policy }
}

func WithTimeouts(t config.TimeoutsConfig) DriverOption {
	return func(d *HTTPDriver) { d.timeouts = t }
}

func WithMetrics(m *metrics.Metrics) DriverOption {
	return func(d *HTTPDriver) { d.metrics = m }
}

func WithRegistry(r *lifecycle.ActiveRequestRegistry) DriverOption {
	return func(d *HTTPDriver) { d.registry = r }
}

func WithOnFinalize(fn func(*lifecycle.RequestContext)) DriverOption {
	return func(d *HTTPDriver) { d.onFinalize = fn }
}

func WithAPIKey(apiKey string) DriverOption {
	return func(d *HTTPDriver) { d.apiKey = strings.TrimSpace(apiKey) }
}

func WithForwardMockHeaders(forward bool) DriverOption {
	return func(d *HTTPDriver) { d.forwardMockHeaders = forward }
}

func WithTrustPriorityHeader(trust bool) DriverOption {
	return func(d *HTTPDriver) { d.trustPriorityHeader = trust }
}

func WithUnhealthyThreshold(threshold int) DriverOption {
	return func(d *HTTPDriver) {
		if threshold >= 1 {
			d.unhealthyThreshold = threshold
		}
	}
}

func WithHalfOpenAfter(dur time.Duration) DriverOption {
	return func(d *HTTPDriver) {
		if dur >= 0 {
			d.halfOpenAfter = dur
		}
	}
}

func newUpstreamTransport() *http.Transport {
	var transport *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		transport = dt.Clone()
	} else {
		transport = &http.Transport{}
	}
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport.DialContext = dialer.DialContext
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.DisableCompression = true
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 128
	transport.IdleConnTimeout = 90 * time.Second
	return transport
}

func NewHTTPDriver(baseURL, healthPath string, propagateCancel bool, opts ...DriverOption) *HTTPDriver {
	if healthPath == "" {
		healthPath = "/health"
	}
	upBaseCtx, cancelAllUp := context.WithCancel(context.Background())
	d := &HTTPDriver{
		baseURL:            strings.TrimRight(baseURL, "/"),
		healthPath:         healthPath,
		policy:             "fifo",
		propagateCancel:    propagateCancel,
		unhealthyThreshold: 3,
		halfOpenAfter:      2 * time.Second,
		healthState:        healthOpen,
		upstreamBaseCtx:    upBaseCtx,
		cancelAllUpstream:  cancelAllUp,
		timeouts: config.TimeoutsConfig{
			QueueTimeoutMs:      5000,
			TTFTTimeoutMs:       10000,
			StreamIdleTimeoutMs: 10000,
			MaxRequestTimeoutMs: 120000,
		},
		client: &http.Client{
			Transport: newUpstreamTransport(),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		modelsTimeout:      modelsRequestTimeout,
		nonStreamRespLimit: maxNonStreamRespBytes,
		passthroughLimit:   maxErrorPassthroughBytes,
	}
	d.upstreamHealthy.Store(false)
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if d.sched == nil {
		d.sched = scheduler.New(2, 16, scheduler.NewFIFOQueue())
	}
	if d.registry == nil {
		d.registry = lifecycle.NewRegistry()
	}
	if d.metrics == nil {
		d.metrics = metrics.New(d.sched.MaxConcurrency(), d.sched.MaxQueueSize())
	}
	d.metrics.UpstreamHealthy.Set(0)
	d.sched.SetOnStateChange(d.syncQueueGauges)
	return d
}

func (d *HTTPDriver) Scheduler() *scheduler.Scheduler            { return d.sched }
func (d *HTTPDriver) RateLimiter() *ratelimit.Limiter            { return d.limiter }
func (d *HTTPDriver) Metrics() *metrics.Metrics                  { return d.metrics }
func (d *HTTPDriver) Registry() *lifecycle.ActiveRequestRegistry { return d.registry }
func (d *HTTPDriver) IsUpstreamHealthy() bool                    { return d.upstreamHealthy.Load() }

// CloseIdleConnections closes any idle keep-alive connections held by the upstream HTTP client.
func (d *HTTPDriver) CloseIdleConnections() {
	if d.client != nil {
		d.client.CloseIdleConnections()
	}
}

// ActiveCount returns the current number of active requests tracked in the registry.
func (d *HTTPDriver) ActiveCount() int {
	if d.registry == nil {
		return 0
	}
	return d.registry.ActiveCount()
}

func (d *HTTPDriver) getModelsTimeout() time.Duration {
	if d.modelsTimeout > 0 {
		return d.modelsTimeout
	}
	return modelsRequestTimeout
}

func (d *HTTPDriver) getNonStreamLimit() int64 {
	if d.nonStreamRespLimit > 0 {
		return d.nonStreamRespLimit
	}
	return maxNonStreamRespBytes
}

func (d *HTTPDriver) getPassthroughLimit() int64 {
	if d.passthroughLimit > 0 {
		return d.passthroughLimit
	}
	return maxErrorPassthroughBytes
}

func (d *HTTPDriver) v1URL(endpoint string) string {
	base := strings.TrimRight(d.baseURL, "/")
	if strings.HasSuffix(base, "/v1") {
		return base + endpoint
	}
	return base + "/v1" + endpoint
}

func (d *HTTPDriver) healthURL() string {
	base := strings.TrimRight(d.baseURL, "/")
	if strings.HasSuffix(base, "/v1") && (d.healthPath == "/v1" || strings.HasPrefix(d.healthPath, "/v1/")) {
		return strings.TrimSuffix(base, "/v1") + d.healthPath
	}
	return base + d.healthPath
}

func (d *HTTPDriver) HealthState() string {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	return d.healthState.String()
}

// BeginShutdown marks the driver as shutting down and fail-fasts all queued requests
// with 503 shutting_down while allowing currently running streams to finish during grace.
func (d *HTTPDriver) BeginShutdown() int {
	d.shuttingDown.Store(true)
	return d.sched.Close()
}

// CancelUpstream cancels all remaining in-flight upstream contexts (called after shutdown grace expires).
func (d *HTTPDriver) CancelUpstream() {
	d.cancelAllUpstream()
}

func (d *HTTPDriver) allowUpstreamTraffic() (allowed bool, halfOpenGen uint64) {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	switch d.healthState {
	case healthClosed:
		return true, 0
	case healthOpen:
		if !d.openedAt.IsZero() && d.halfOpenAfter > 0 && time.Since(d.openedAt) >= d.halfOpenAfter {
			d.healthState = healthHalfOpen
			d.halfOpenInFlight = true
			d.halfOpenGen++
			return true, d.halfOpenGen
		}
		return false, 0
	case healthHalfOpen:
		if !d.halfOpenInFlight {
			d.halfOpenInFlight = true
			d.halfOpenGen++
			return true, d.halfOpenGen
		}
		return false, 0
	default:
		return false, 0
	}
}

func (d *HTTPDriver) abortHalfOpenProbe(gen uint64) {
	if gen == 0 {
		return
	}
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	if d.healthState == healthHalfOpen && d.halfOpenGen == gen {
		d.healthState = healthOpen
		d.halfOpenInFlight = false
	}
}

func (d *HTTPDriver) recordUpstreamSuccess() {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	d.healthState = healthClosed
	d.halfOpenInFlight = false
	d.consecFailures = 0
	d.openedAt = time.Time{}
	d.upstreamHealthy.Store(true)
	d.metrics.UpstreamHealthy.Set(1)
}

func (d *HTTPDriver) recordUpstreamFailure(threshold int) {
	d.healthMu.Lock()
	defer d.healthMu.Unlock()
	if threshold < 1 {
		threshold = d.unhealthyThreshold
	}
	if threshold < 1 {
		threshold = 3
	}
	switch d.healthState {
	case healthHalfOpen:
		d.healthState = healthOpen
		d.halfOpenInFlight = false
		d.openedAt = time.Now()
		d.consecFailures++
		d.upstreamHealthy.Store(false)
		d.metrics.UpstreamHealthy.Set(0)
	case healthOpen:
		d.consecFailures++
		d.openedAt = time.Now()
		d.upstreamHealthy.Store(false)
		d.metrics.UpstreamHealthy.Set(0)
	case healthClosed:
		d.consecFailures++
		if d.consecFailures >= threshold {
			d.healthState = healthOpen
			d.openedAt = time.Now()
			d.upstreamHealthy.Store(false)
			d.metrics.UpstreamHealthy.Set(0)
		}
	}
}

func (d *HTTPDriver) applyAuthHeader(dst, src http.Header) {
	if d.apiKey != "" {
		if len(d.apiKey) >= 7 && strings.EqualFold(d.apiKey[:7], "bearer ") {
			dst.Set("Authorization", "Bearer "+strings.TrimSpace(d.apiKey[7:]))
		} else {
			dst.Set("Authorization", "Bearer "+d.apiKey)
		}
		return
	}
	if src != nil {
		if auth := src.Get("Authorization"); auth != "" {
			dst.Set("Authorization", auth)
		}
	}
}

func (d *HTTPDriver) CheckHealth(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.healthURL(), nil)
	if err != nil {
		return err
	}
	d.applyAuthHeader(req.Header, nil)
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("upstream health returned %d", resp.StatusCode)
	}
	return nil
}

func (d *HTTPDriver) ProbeOnce(ctx context.Context, unhealthyThreshold int) error {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := d.CheckHealth(probeCtx)
	if err != nil {
		d.recordUpstreamFailure(unhealthyThreshold)
		return err
	}
	d.recordUpstreamSuccess()
	return nil
}

// StartHealthLoop periodically probes upstream health until ctx is canceled.
// Callers should invoke ProbeOnce synchronously before serving to establish initial readiness.
func (d *HTTPDriver) StartHealthLoop(ctx context.Context, interval time.Duration, unhealthyThreshold int) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	d.healthMu.Lock()
	if unhealthyThreshold >= 1 {
		d.unhealthyThreshold = unhealthyThreshold
	}
	if d.halfOpenAfter <= 0 {
		d.halfOpenAfter = interval
	}
	d.healthMu.Unlock()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = d.ProbeOnce(ctx, unhealthyThreshold)
		}
	}
}

func (d *HTTPDriver) syncQueueGauges() {
	d.gaugeMu.Lock()
	defer d.gaugeMu.Unlock()
	st := d.sched.Stats()
	d.metrics.InflightRequests.WithLabelValues("queued").Set(float64(st.Queued))
	d.metrics.InflightRequests.WithLabelValues("running").Set(float64(st.InFlight))
}

func (d *HTTPDriver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /readyz", d.handleReadyz)
	mux.Handle("GET /metrics", d.metrics.Handler())
	mux.HandleFunc("GET /api/status", d.handleAPIStatus)
	mux.HandleFunc("GET /ui", d.handleUI)
	mux.HandleFunc("GET /v1/models", d.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", d.handleChatCompletions)
	mux.HandleFunc("DELETE /v1/requests/{id}", d.handleCancelRequest)
	mux.HandleFunc("POST /v1/requests/{id}/cancel", d.handleCancelRequest)
	return mux
}

func (d *HTTPDriver) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if d.shuttingDown.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_ready","upstream":"shutting_down"}`))
		return
	}
	if !d.upstreamHealthy.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_ready","upstream":"unhealthy"}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ready","upstream":"healthy"}`))
}

func (d *HTTPDriver) handleAPIStatus(w http.ResponseWriter, _ *http.Request) {
	st := d.sched.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"policy":           d.policy,
		"propagate_cancel": d.propagateCancel,
		"upstream_healthy": d.upstreamHealthy.Load(),
		"health_state":     d.HealthState(),
		"in_flight":        st.InFlight,
		"queued":           st.Queued,
		"max_concurrency":  d.sched.MaxConcurrency(),
		"max_queue_size":   d.sched.MaxQueueSize(),
		"active_registry":  d.registry.ActiveCount(),
	})
}

func (d *HTTPDriver) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, statusUIHTML)
}

const statusUIHTML = `<!doctype html>
<html lang="zh"><head><meta charset="utf-8"><title>InferGate Status</title>
<style>body{font-family:system-ui,sans-serif;max-width:720px;margin:40px auto;padding:0 16px;background:#0f172a;color:#e2e8f0}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:20px 0}.card{background:#1e293b;padding:16px;border-radius:10px}
.val{font-size:28px;font-weight:700;margin-top:6px}.small{font-size:18px}.ok{color:#34d399}.warn{color:#fbbf24}.bad{color:#f87171}
.err{background:#7f1d1d;color:#fecaca;padding:12px 16px;border-radius:10px;margin:16px 0}a{color:#38bdf8}</style></head>
<body><h2>InferGate 实时网关状态</h2>
<div id="err" class="err" hidden></div>
<div id="grid" class="grid"></div>
<p>Prometheus 指标：<a href="/metrics">/metrics</a> | JSON：<a href="/api/status">/api/status</a></p>
<script>
function makeCard(label,value,cls){
  const card=document.createElement('div');
  card.className='card';
  const title=document.createElement('div');
  title.textContent=label;
  const val=document.createElement('div');
  val.className='val'+(cls?' '+cls:'');
  val.textContent=String(value);
  card.appendChild(title);
  card.appendChild(val);
  return card;
}
async function tick(){
  const errEl=document.getElementById('err');
  const grid=document.getElementById('grid');
  try{
    const resp=await fetch('/api/status',{cache:'no-store'});
    if(!resp.ok){throw new Error('HTTP '+resp.status);}
    const s=await resp.json();
    errEl.hidden=true;
    errEl.textContent='';
    const hs=String(s.health_state||'unknown').toLowerCase();
    let stateLabel=hs.toUpperCase();
    let stateCls='bad';
    if(hs==='closed'){stateLabel='CLOSED';stateCls='ok';}
    else if(hs==='half_open'){stateLabel='HALF_OPEN';stateCls='warn';}
    else if(hs==='open'){stateLabel='OPEN';stateCls='bad';}
    grid.replaceChildren(
      makeCard('Upstream',stateLabel,stateCls),
      makeCard('In-Flight Slots',s.in_flight+' / '+s.max_concurrency,''),
      makeCard('Queued',s.queued+' / '+s.max_queue_size,''),
      makeCard('Policy',s.policy,'small'),
      makeCard('Propagate Cancel',s.propagate_cancel,'small'),
      makeCard('Active Registry',s.active_registry,'')
    );
  }catch(e){
    errEl.hidden=false;
    errEl.textContent='Status unavailable: '+(e&&e.message?e.message:String(e));
    grid.replaceChildren(makeCard('Upstream','UNREACHABLE','bad'));
  }finally{
    setTimeout(tick,1000);
  }
}
tick();
</script></body></html>`

func (d *HTTPDriver) handleCancelRequest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	prev, ok := d.registry.Cancel(id)
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"request_id": id,
			"cancelled":  false,
			"error":      "request not found or already completed",
		})
		return
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"request_id":     id,
		"cancelled":      true,
		"previous_state": prev.String(),
	})
}

func (d *HTTPDriver) handleModels(w http.ResponseWriter, r *http.Request) {
	if d.shuttingDown.Load() {
		writeOpenAIError(w, http.StatusServiceUnavailable, "shutting_down", "gateway is shutting down", "")
		return
	}
	allowed, halfOpenGen := d.allowUpstreamTraffic()
	if !allowed {
		writeOpenAIError(w, http.StatusServiceUnavailable, "upstream_unavailable", "upstream health gate open", "")
		return
	}
	probeResolved := false
	defer func() {
		if halfOpenGen != 0 && !probeResolved {
			d.abortHalfOpenProbe(halfOpenGen)
		}
	}()

	ctx, cancel := context.WithTimeout(r.Context(), d.getModelsTimeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.v1URL("/models"), nil)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", err.Error(), "")
		return
	}
	d.applyAuthHeader(req.Header, r.Header)

	resp, err := d.client.Do(req)
	if err != nil {
		if r.Context().Err() == nil && !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) && r.Context().Err() == nil {
			writeOpenAIError(w, http.StatusGatewayTimeout, "upstream_timeout", "upstream models request timed out", "")
			return
		}
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", err.Error(), "")
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 500 {
		d.recordUpstreamFailure(0)
		probeResolved = true
	} else if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		d.recordUpstreamSuccess()
		probeResolved = true
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, d.getPassthroughLimit()))
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", fmt.Sprintf("upstream returned unexpected redirect status %d", resp.StatusCode), "")
		return
	}

	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, d.getPassthroughLimit()))
}

func genRequestID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "req_" + hex.EncodeToString(b[:])
}

func isValidRequestID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

func clampPriority(p int) int {
	if p > maxPriorityAbs {
		return maxPriorityAbs
	}
	if p < -maxPriorityAbs {
		return -maxPriorityAbs
	}
	return p
}

func resetTimerGo122(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// readSSELine reads a single '\n'-terminated line from r while enforcing a hard cap of maxBytes
// to prevent OOM on malformed/unbounded upstream SSE lines. Always returns an owned slice copy
// decoupled from r's pooled internal buffer.
func readSSELine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(frag) > 0 {
			if len(buf)+len(frag) > maxBytes {
				return nil, errSSELineTooLong
			}
			buf = append(buf, frag...)
		}
		if err == nil {
			return buf, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return buf, err
	}
}

// parseSSEDataPayload strips "data:" and optional single leading space per SSE spec.
func parseSSEDataPayload(line []byte) ([]byte, bool) {
	if !bytes.HasPrefix(line, []byte("data:")) {
		return nil, false
	}
	p := line[len("data:"):]
	if len(p) > 0 && p[0] == ' ' {
		p = p[1:]
	}
	return bytes.TrimRight(p, "\r\n"), true
}

const sseWriteAbortGrace = 50 * time.Millisecond

// jsonObjectTracker incrementally tracks top-level JSON object brace balance across
// multi-line SSE `data:` payloads in O(N) time so pre-header JSON error detection
// only invokes json.Unmarshal once a top-level `{...}` object actually closes.
type jsonObjectTracker struct {
	started  bool
	inString bool
	escaped  bool
	depth    int
	invalid  bool
}

func (t *jsonObjectTracker) reset() {
	*t = jsonObjectTracker{}
}

func (t *jsonObjectTracker) feed(b []byte) {
	if t.invalid {
		return
	}
	for _, c := range b {
		if !t.started {
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				continue
			}
			if c != '{' {
				t.invalid = true
				return
			}
			t.started = true
			t.depth = 1
			continue
		}
		if t.depth == 0 {
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				continue
			}
			t.invalid = true
			return
		}
		if t.inString {
			if t.escaped {
				t.escaped = false
			} else if c == '\\' {
				t.escaped = true
			} else if c == '"' {
				t.inString = false
			}
			continue
		}
		switch c {
		case '"':
			t.inString = true
		case '{':
			t.depth++
		case '}':
			t.depth--
			if t.depth < 0 {
				t.invalid = true
				return
			}
		}
	}
}

func (t *jsonObjectTracker) closedObject() bool {
	return t.started && !t.invalid && !t.inString && t.depth == 0
}

func updateTrailingNewlines(cur int, data []byte) int {
	if len(data) == 0 {
		return cur
	}
	nl := 0
	for i := len(data) - 1; i >= 0; i-- {
		b := data[i]
		if b == '\n' {
			nl++
			if nl >= 2 {
				return 2
			}
		} else if b != '\r' {
			return nl
		}
	}
	if cur+nl > 2 {
		return 2
	}
	return cur + nl
}

func isNonNullJSONRaw(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("false")) {
		return false
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return s != ""
	}
	return true
}

// isErrorJSONPayload detects JSON payloads containing a non-null top-level "error" field even without "event: error".
func isErrorJSONPayload(payload []byte) bool {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var obj struct {
		Error json.RawMessage `json:"error"`
	}
	return json.Unmarshal(trimmed, &obj) == nil && isNonNullJSONRaw(obj.Error)
}

// hasNonEmptyFunctionCall reports whether a legacy OpenAI function_call JSON object
// carries a non-empty name or arguments string.
func hasNonEmptyFunctionCall(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var fc struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	}
	if json.Unmarshal(trimmed, &fc) != nil {
		return false
	}
	return fc.Name != "" || fc.Arguments != ""
}

// isContentTokenChunk returns true only for actual generated content, reasoning_content, tool_calls,
// or non-empty legacy function_call deltas (excludes empty finish_reason:"stop", role-only,
// empty function_call fragments, usage-only, and error JSON frames; treats "error": null/false/"" as no error).
func isContentTokenChunk(payload []byte) bool {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var chunk struct {
		Error   json.RawMessage `json:"error"`
		Choices []struct {
			Delta struct {
				Content          string          `json:"content"`
				ReasoningContent string          `json:"reasoning_content"`
				ToolCalls        json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage `json:"function_call"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(trimmed, &chunk); err != nil {
		return false
	}
	if isNonNullJSONRaw(chunk.Error) {
		return false
	}
	for _, ch := range chunk.Choices {
		if ch.Delta.Content != "" || ch.Delta.ReasoningContent != "" {
			return true
		}
		if len(ch.Delta.ToolCalls) > 0 {
			var tc []json.RawMessage
			if json.Unmarshal(ch.Delta.ToolCalls, &tc) == nil && len(tc) > 0 {
				return true
			}
		}
		if hasNonEmptyFunctionCall(ch.Delta.FunctionCall) {
			return true
		}
	}
	return false
}

func extractUsageTokens(payload []byte) (promptTokens, completionTokens int64) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0, 0
	}
	var u struct {
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(trimmed, &u) == nil {
		return u.Usage.PromptTokens, u.Usage.CompletionTokens
	}
	return 0, 0
}

// estimateNonStreamCompletionTokens provides a fallback completion token estimate when a
// non-streaming 200 OK response omits the OpenAI usage block, preventing P3 TPM Reconcile
// from refunding 100% of reserved completion tokens.
func estimateNonStreamCompletionTokens(payload []byte) int64 {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0
	}
	var resp struct {
		Choices []struct {
			Message struct {
				Content          string          `json:"content"`
				ReasoningContent string          `json:"reasoning_content"`
				ToolCalls        json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage `json:"function_call"`
			} `json:"message"`
			Text string `json:"text"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(trimmed, &resp); err != nil || len(resp.Choices) == 0 {
		return 0
	}
	ascii := 0
	nonASCII := 0
	countStr := func(s string) {
		for _, r := range s {
			if r < utf8.RuneSelf {
				ascii++
			} else {
				nonASCII++
			}
		}
	}
	countCompactJSON := func(raw json.RawMessage) {
		rawTrimmed := bytes.TrimSpace(raw)
		var compacted bytes.Buffer
		if json.Compact(&compacted, rawTrimmed) == nil {
			countStr(compacted.String())
			return
		}
		countStr(string(rawTrimmed))
	}
	hasAny := false
	for _, ch := range resp.Choices {
		if ch.Message.Content != "" {
			hasAny = true
			countStr(ch.Message.Content)
		}
		if ch.Message.ReasoningContent != "" {
			hasAny = true
			countStr(ch.Message.ReasoningContent)
		}
		if ch.Text != "" {
			hasAny = true
			countStr(ch.Text)
		}
		if len(ch.Message.ToolCalls) > 0 {
			var tc []json.RawMessage
			if json.Unmarshal(ch.Message.ToolCalls, &tc) == nil && len(tc) > 0 {
				hasAny = true
				countCompactJSON(ch.Message.ToolCalls)
			}
		}
		if hasNonEmptyFunctionCall(ch.Message.FunctionCall) {
			hasAny = true
			countCompactJSON(ch.Message.FunctionCall)
		}
	}
	if !hasAny {
		return 0
	}
	est := int64(ascii/4 + (nonASCII*2+2)/3)
	if est < 1 {
		return 1
	}
	return est
}

func readLimitedBody(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errNonStreamRespTooLarge
	}
	return data, nil
}

func (d *HTTPDriver) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	reqID := r.Header.Get("X-Request-ID")
	if !isValidRequestID(reqID) {
		reqID = genRequestID()
	}
	w.Header().Set("X-Request-ID", reqID)

	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeOpenAIError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 8MiB limit", reqID)
			return
		}
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "failed to read request body", reqID)
		return
	}
	trimmedBody := bytes.TrimSpace(rawBody)
	if len(trimmedBody) == 0 || trimmedBody[0] != '{' {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "request body must be a JSON object", reqID)
		return
	}
	var peek struct {
		Stream              bool `json:"stream"`
		MaxTokens           int  `json:"max_tokens"`
		MaxCompletionTokens int  `json:"max_completion_tokens"`
	}
	if err := json.Unmarshal(trimmedBody, &peek); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "invalid JSON request body", reqID)
		return
	}
	maxTokens := peek.MaxTokens
	if maxTokens <= 0 {
		maxTokens = peek.MaxCompletionTokens
	}

	estPrompt := scheduler.EstimatePromptTokens(rawBody)
	priority := 0
	if d.trustPriorityHeader {
		if ps := strings.TrimSpace(r.Header.Get("X-Priority")); ps != "" {
			if n, err := strconv.Atoi(ps); err == nil {
				priority = clampPriority(n)
			}
		}
	}
	deadlineMs, tier := scheduler.ComputeVirtualDeadline(time.Now(), estPrompt, priority)

	var explicitCanceled atomic.Bool
	var clientCanceled atomic.Bool
	var usagePromptTokens atomic.Int64
	var usageCompTokens atomic.Int64
	var drainedCompTokens atomic.Int64
	var estNonStreamCompTokens atomic.Int64
	var rlRes atomic.Pointer[ratelimit.Reservation]
	reqCtx, cancelReq := context.WithCancel(r.Context())
	defer cancelReq()

	rc := lifecycle.NewRequestContext(reqID, func(final *lifecycle.RequestContext) {
		var forwardedComp int64
		var reconcileComp int64
		if peek.Stream {
			forwardedComp = final.Chunks()
			if !clientCanceled.Load() {
				if u := usageCompTokens.Load(); u > 0 {
					forwardedComp = u
				}
			}
			reconcileComp = final.Chunks() + drainedCompTokens.Load()
			if u := usageCompTokens.Load(); u > 0 {
				reconcileComp = u
			}
		} else {
			if u := usageCompTokens.Load(); u > 0 {
				reconcileComp = u
				if !clientCanceled.Load() {
					forwardedComp = u
				}
			} else if est := estNonStreamCompTokens.Load(); est > 0 {
				reconcileComp = est
				if !clientCanceled.Load() {
					forwardedComp = est
				}
			}
		}
		var promptTokens int64
		dispatched := !final.DispatchedAt().IsZero()
		if dispatched {
			promptTokens = int64(estPrompt)
		}
		if res := rlRes.Load(); res != nil {
			if dispatched {
				actualPrompt := estPrompt
				if up := int(usagePromptTokens.Load()); up > 0 {
					actualPrompt = up
				}
				res.Reconcile(actualPrompt, int(reconcileComp))
			} else {
				res.Cancel()
			}
		}
		var tpot time.Duration
		if final.TerminalState() == lifecycle.StateCompleted {
			tpot = final.TPOT()
		}
		d.metrics.RecordFinal(
			final.TerminalState().String(),
			tier,
			final.QueueWait(),
			final.TTFT(),
			final.UpstreamTTFT(),
			tpot,
			final.E2E(),
			promptTokens,
			forwardedComp,
		)
		if d.onFinalize != nil {
			d.onFinalize(final)
		}
	})

	if !d.registry.TryRegister(reqID, func() {
		explicitCanceled.Store(true)
		cancelReq()
	}, rc.State) {
		writeOpenAIError(w, http.StatusConflict, "duplicate_request_id", "an active request with this X-Request-ID already exists", reqID)
		return
	}
	defer d.registry.Unregister(reqID)

	cancelSource := func() string {
		if explicitCanceled.Load() {
			return "explicit_api"
		}
		return "client_disconnect"
	}

	if d.shuttingDown.Load() {
		rc.Finalize(lifecycle.StateCanceledInQueue)
		writeOpenAIError(w, http.StatusServiceUnavailable, "shutting_down", "gateway is shutting down", reqID)
		return
	}

	allowed, halfOpenGen := d.allowUpstreamTraffic()
	if !allowed {
		rc.Finalize(lifecycle.StateUpstreamError)
		writeOpenAIError(w, http.StatusServiceUnavailable, "upstream_unavailable", "upstream health gate open", reqID)
		return
	}
	probeResolved := false
	defer func() {
		if halfOpenGen != 0 && !probeResolved {
			d.abortHalfOpenProbe(halfOpenGen)
		}
	}()

	// P3: Two-phase Reserve & Reconcile RPM/TPM rate limiter (before scheduler Acquire).
	if d.limiter != nil {
		res, retryAfter, rlErr := d.limiter.Reserve(estPrompt, maxTokens)
		if rlErr != nil {
			rc.Finalize(lifecycle.StateRejectedRateLimit)
			if errors.Is(rlErr, ratelimit.ErrExceedsCapacity) {
				writeOpenAIError(w, http.StatusRequestEntityTooLarge, "token_limit_exceeded", "estimated request tokens exceed configured TPM capacity", reqID)
				return
			}
			retrySec := int(math.Ceil(retryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded", reqID)
			return
		}
		rlRes.Store(res)
		defer res.Cancel()
	}

	// Tier 1: Bounded queue + concurrency slot acquisition.
	// WithOnEnqueue transitions rc to StateQueued under the scheduler lock right after push
	// so live observers (e.g. DELETE /v1/requests/{id}) see previous_state="queued".
	release, _, acqErr := d.sched.AcquireWithDeadline(
		reqCtx,
		reqID,
		deadlineMs,
		d.timeouts.QueueTimeout(),
		scheduler.WithOnEnqueue(func(at time.Time) {
			rc.MarkQueuedAt(at)
		}),
	)
	d.syncQueueGauges()
	if acqErr != nil {
		switch {
		case errors.Is(acqErr, scheduler.ErrShuttingDown):
			rc.Finalize(lifecycle.StateCanceledInQueue)
			writeOpenAIError(w, http.StatusServiceUnavailable, "shutting_down", "gateway is shutting down", reqID)
		case errors.Is(acqErr, scheduler.ErrQueueFull):
			rc.Finalize(lifecycle.StateRejectedQueueFull)
			w.Header().Set("Retry-After", "1")
			writeOpenAIError(w, http.StatusTooManyRequests, "queue_full", "inference queue is full", reqID)
		case errors.Is(acqErr, scheduler.ErrQueueTimeout):
			rc.Finalize(lifecycle.StateQueueTimeout)
			writeOpenAIError(w, http.StatusGatewayTimeout, "queue_timeout", "queue wait timeout exceeded", reqID)
		default:
			rc.Finalize(lifecycle.StateCanceledInQueue)
			if explicitCanceled.Load() && r.Context().Err() == nil {
				writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled while queued", reqID)
			}
		}
		return
	}
	defer func() {
		release()
		d.syncQueueGauges()
	}()

	// Re-check shutdown and cancellation right after Acquire before dispatching upstream.
	if d.shuttingDown.Load() {
		rc.Finalize(lifecycle.StateCanceledInQueue)
		writeOpenAIError(w, http.StatusServiceUnavailable, "shutting_down", "gateway is shutting down", reqID)
		return
	}
	if reqCtx.Err() != nil {
		rc.Finalize(lifecycle.StateCanceledInQueue)
		if explicitCanceled.Load() && r.Context().Err() == nil {
			writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled before dispatch", reqID)
		}
		return
	}

	// Tier 4: Max request duration outer hard cap (derived from upstreamBaseCtx for post-grace shutdown cancel).
	maxDur := d.timeouts.MaxRequestTimeout()
	var upstreamCtx context.Context
	var cancelUpstream context.CancelFunc
	if maxDur > 0 {
		upstreamCtx, cancelUpstream = context.WithTimeout(d.upstreamBaseCtx, maxDur)
	} else {
		upstreamCtx, cancelUpstream = context.WithCancel(d.upstreamBaseCtx)
	}
	defer cancelUpstream()

	upReq, err := http.NewRequestWithContext(upstreamCtx, http.MethodPost, d.v1URL("/chat/completions"), bytes.NewReader(rawBody))
	if err != nil {
		rc.Finalize(lifecycle.StateUpstreamError)
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", err.Error(), reqID)
		return
	}
	upReq.Header.Set("Content-Type", "application/json")
	upReq.Header.Set("X-Request-ID", reqID)
	d.applyAuthHeader(upReq.Header, r.Header)
	if d.forwardMockHeaders {
		for k, vals := range r.Header {
			if strings.HasPrefix(strings.ToLower(k), "x-mock-") {
				for _, v := range vals {
					upReq.Header.Add(k, v)
				}
			}
		}
	}

	rc.MarkRunning()

	// Tier 2: TTFT timeout (streaming only).
	ttftDur := d.timeouts.TTFTTimeout()
	var ttftTimer *time.Timer
	var ttftCh <-chan time.Time
	stopTTFTTimer := func() {
		if ttftTimer != nil {
			if !ttftTimer.Stop() {
				select {
				case <-ttftTimer.C:
				default:
				}
			}
			ttftCh = nil
		}
	}
	if ttftDur > 0 && peek.Stream {
		ttftTimer = time.NewTimer(ttftDur)
		ttftCh = ttftTimer.C
		defer stopTTFTTimer()
	}

	type doResult struct {
		resp *http.Response
		err  error
	}
	doCh := make(chan doResult, 1)
	go func() {
		resp, err := d.client.Do(upReq)
		doCh <- doResult{resp: resp, err: err}
	}()

	var resp *http.Response
	clientDone := reqCtx.Done()
	clientGone := false
	select {
	case res := <-doCh:
		if res.err != nil {
			if d.shuttingDown.Load() && (errors.Is(upstreamCtx.Err(), context.Canceled) || reqCtx.Err() != nil) {
				rc.Finalize(lifecycle.StateCanceledStreaming)
				return
			}
			if errors.Is(upstreamCtx.Err(), context.DeadlineExceeded) {
				if !d.shuttingDown.Load() {
					d.recordUpstreamFailure(0)
					probeResolved = true
				}
				rc.Finalize(lifecycle.StateMaxDurationTimeout)
				writeOpenAIError(w, http.StatusGatewayTimeout, "max_duration_timeout", "max request duration exceeded", reqID)
				return
			}
			if upstreamCtx.Err() == nil && !d.shuttingDown.Load() {
				d.recordUpstreamFailure(0)
				probeResolved = true
			}
			rc.Finalize(lifecycle.StateUpstreamError)
			writeOpenAIError(w, http.StatusBadGateway, "upstream_error", res.err.Error(), reqID)
			return
		}
		resp = res.resp

	case <-ttftCh:
		tCancel := time.Now()
		cancelUpstream()
		if res := <-doCh; res.resp != nil {
			_ = res.resp.Body.Close()
		}
		d.metrics.CancelPropagateSeconds.WithLabelValues("timeout").Observe(time.Since(tCancel).Seconds())
		if !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
		rc.Finalize(lifecycle.StateTTFTTimeout)
		writeOpenAIError(w, http.StatusGatewayTimeout, "ttft_timeout", "time to first token timeout exceeded", reqID)
		return

	case <-clientDone:
		tCancel := time.Now()
		clientCanceled.Store(true)
		clientGone = true
		if d.propagateCancel {
			cancelUpstream()
			if res := <-doCh; res.resp != nil {
				_ = res.resp.Body.Close()
			}
			d.metrics.CancelPropagateSeconds.WithLabelValues(cancelSource()).Observe(time.Since(tCancel).Seconds())
			rc.Finalize(lifecycle.StateCanceledStreaming)
			if explicitCanceled.Load() && r.Context().Err() == nil {
				writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled while waiting for upstream", reqID)
			}
			return
		}
		if explicitCanceled.Load() && r.Context().Err() == nil {
			writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled while waiting for upstream", reqID)
		}
		select {
		case res := <-doCh:
			if res.err != nil || res.resp == nil {
				if res.err != nil && (upstreamCtx.Err() == nil || errors.Is(upstreamCtx.Err(), context.DeadlineExceeded)) && !d.shuttingDown.Load() {
					d.recordUpstreamFailure(0)
					probeResolved = true
				}
				rc.Finalize(lifecycle.StateCanceledStreaming)
				return
			}
			resp = res.resp
		case <-ttftCh:
			tTimeout := time.Now()
			cancelUpstream()
			if res := <-doCh; res.resp != nil {
				_ = res.resp.Body.Close()
			}
			d.metrics.CancelPropagateSeconds.WithLabelValues("timeout").Observe(time.Since(tTimeout).Seconds())
			if !d.shuttingDown.Load() {
				d.recordUpstreamFailure(0)
				probeResolved = true
			}
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return
		}
	}
	var respBodyCloseOnce sync.Once
	closeRespBody := func() {
		respBodyCloseOnce.Do(func() {
			_ = resp.Body.Close()
		})
	}
	defer closeRespBody()

	respCtrl := http.NewResponseController(w)
	var writeDeadlineMu sync.Mutex
	var writeDeadlineSet bool
	setClientWriteDeadline := func(deadline time.Time) {
		writeDeadlineMu.Lock()
		defer writeDeadlineMu.Unlock()
		if err := respCtrl.SetWriteDeadline(deadline); err == nil {
			writeDeadlineSet = !deadline.IsZero()
		}
	}
	clearClientWriteDeadline := func() {
		writeDeadlineMu.Lock()
		defer writeDeadlineMu.Unlock()
		if writeDeadlineSet {
			_ = respCtrl.SetWriteDeadline(time.Time{})
			writeDeadlineSet = false
		}
	}
	defer clearClientWriteDeadline()

	copyBoundedRespBody := func(dst io.Writer) {
		copyDone := make(chan struct{})
		watchDone := make(chan struct{})
		var initReqDone <-chan struct{}
		if !clientGone {
			initReqDone = reqCtx.Done()
		}
		go func(reqDone <-chan struct{}) {
			defer close(watchDone)
			select {
			case <-copyDone:
				return
			case <-reqDone:
				if d.propagateCancel {
					tCancel := time.Now()
					cancelUpstream()
					closeRespBody()
					setClientWriteDeadline(time.Unix(1, 0))
					d.metrics.CancelPropagateSeconds.WithLabelValues(cancelSource()).Observe(time.Since(tCancel).Seconds())
				} else {
					setClientWriteDeadline(time.Unix(1, 0))
				}
			case <-upstreamCtx.Done():
				closeRespBody()
				if d.shuttingDown.Load() {
					setClientWriteDeadline(time.Unix(1, 0))
				} else {
					setClientWriteDeadline(time.Now().Add(sseWriteAbortGrace))
				}
			}
		}(initReqDone)

		lr := io.LimitReader(resp.Body, d.getPassthroughLimit())
		_, copyErr := io.Copy(dst, lr)
		if copyErr != nil && !d.propagateCancel && dst != io.Discard && reqCtx.Err() != nil && upstreamCtx.Err() == nil {
			_, _ = io.Copy(io.Discard, lr)
		}
		close(copyDone)
		<-watchDone
	}

	if resp.StatusCode >= 500 {
		if !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
	}

	if resp.StatusCode >= 400 {
		stopTTFTTimer()
		if clientGone {
			copyBoundedRespBody(io.Discard)
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return
		}
		rc.Finalize(lifecycle.StateUpstreamError)
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		copyBoundedRespBody(w)
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		stopTTFTTimer()
		copyBoundedRespBody(io.Discard)
		if clientGone {
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return
		}
		rc.Finalize(lifecycle.StateUpstreamError)
		writeOpenAIError(w, http.StatusBadGateway, "upstream_error", fmt.Sprintf("upstream returned unexpected status %d", resp.StatusCode), reqID)
		return
	}

	recordNonStreamUsage := func(data []byte) {
		up, comp := extractUsageTokens(data)
		if up > 0 {
			usagePromptTokens.Store(up)
		}
		if comp > 0 {
			usageCompTokens.Store(comp)
		} else if est := estimateNonStreamCompletionTokens(data); est > 0 {
			estNonStreamCompTokens.Store(est)
		}
	}

	if !peek.Stream {
		stopTTFTTimer()
		nonStreamLimit := d.getNonStreamLimit()
		bodyCh := make(chan struct {
			data []byte
			err  error
		}, 1)
		go func() {
			data, err := readLimitedBody(resp.Body, nonStreamLimit)
			bodyCh <- struct {
				data []byte
				err  error
			}{data: data, err: err}
		}()

		var nonStreamClientDone <-chan struct{}
		if !clientGone {
			nonStreamClientDone = clientDone
		}

		select {
		case br := <-bodyCh:
			if br.err != nil {
				if clientGone {
					rc.Finalize(lifecycle.StateCanceledStreaming)
					return
				}
				if d.shuttingDown.Load() && (errors.Is(upstreamCtx.Err(), context.Canceled) || reqCtx.Err() != nil) {
					rc.Finalize(lifecycle.StateCanceledStreaming)
					return
				}
				if errors.Is(upstreamCtx.Err(), context.DeadlineExceeded) {
					if !d.shuttingDown.Load() {
						d.recordUpstreamFailure(0)
						probeResolved = true
					}
					rc.Finalize(lifecycle.StateMaxDurationTimeout)
					writeOpenAIError(w, http.StatusGatewayTimeout, "max_duration_timeout", "max request duration exceeded", reqID)
					return
				}
				rc.Finalize(lifecycle.StateUpstreamError)
				writeOpenAIError(w, http.StatusBadGateway, "upstream_error", br.err.Error(), reqID)
				return
			}
			d.recordUpstreamSuccess()
			probeResolved = true
			recordNonStreamUsage(br.data)
			if clientGone {
				rc.Finalize(lifecycle.StateCanceledStreaming)
				return
			}
			rc.Finalize(lifecycle.StateCompleted)
			if ct := resp.Header.Get("Content-Type"); ct != "" {
				w.Header().Set("Content-Type", ct)
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(br.data)
		case <-nonStreamClientDone:
			tCancel := time.Now()
			clientCanceled.Store(true)
			if d.propagateCancel {
				cancelUpstream()
				closeRespBody()
			}
			br := <-bodyCh
			if d.propagateCancel {
				d.metrics.CancelPropagateSeconds.WithLabelValues(cancelSource()).Observe(time.Since(tCancel).Seconds())
			} else if br.err == nil {
				d.recordUpstreamSuccess()
				probeResolved = true
				recordNonStreamUsage(br.data)
			}
			rc.Finalize(lifecycle.StateCanceledStreaming)
			if explicitCanceled.Load() && r.Context().Err() == nil {
				writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled explicitly", reqID)
			}
		}
		return
	}

	if _, ok := w.(http.Flusher); !ok && !clientGone {
		rc.Finalize(lifecycle.StateUpstreamError)
		writeOpenAIError(w, http.StatusInternalServerError, "streaming_unsupported", "response writer does not support flushing", reqID)
		return
	}

	type lineMsg struct {
		line []byte
		err  error
	}
	lineCh := make(chan lineMsg)
	stopRead := make(chan struct{})
	var readWG sync.WaitGroup
	readWG.Add(1)
	go func() {
		defer readWG.Done()
		reader := sseReaderPool.Get().(*bufio.Reader)
		reader.Reset(resp.Body)
		defer func() {
			reader.Reset(nil)
			sseReaderPool.Put(reader)
		}()
		for {
			line, readErr := readSSELine(reader, maxSSELineBytes)
			if len(line) > 0 || readErr != nil {
				select {
				case lineCh <- lineMsg{line: line, err: readErr}:
				case <-stopRead:
					return
				}
			}
			if readErr != nil {
				return
			}
		}
	}()

	var closeOnce sync.Once
	closeStream := func(measureSource string) {
		closeOnce.Do(func() {
			tStart := time.Now()
			close(stopRead)
			if d.propagateCancel || measureSource == "timeout" {
				cancelUpstream()
			}
			closeRespBody()
			readWG.Wait()
			if measureSource != "" {
				d.metrics.CancelPropagateSeconds.WithLabelValues(measureSource).Observe(time.Since(tStart).Seconds())
			}
		})
	}
	defer closeStream("")

	headersCommitted := false
	firstTokenSeen := false
	upstreamSuccessRecorded := false
	sawErrorEventHeader := false
	var sawDone atomic.Bool
	var writeAbortedByMaxDuration atomic.Bool
	var eventLines [][]byte
	eventBytes := 0
	eventType := ""
	var eventDataBuf []byte
	eventDataCount := 0
	eventHasNonEmptyData := false
	var eventJSONTracker jsonObjectTracker
	eventCheckedClosedJSON := false
	eventHasJSONError := false
	idleDur := d.timeouts.StreamIdleTimeout()
	var idleTimer *time.Timer
	var idleCh <-chan time.Time

	resetEvent := func() {
		eventLines = eventLines[:0]
		eventBytes = 0
		eventType = ""
		eventDataBuf = eventDataBuf[:0]
		eventDataCount = 0
		eventHasNonEmptyData = false
		eventJSONTracker.reset()
		eventCheckedClosedJSON = false
		eventHasJSONError = false
	}

	stopIdleTimer := func() {
		if idleTimer != nil && !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
	}
	defer stopIdleTimer()

	armOrResetIdleTimer := func() {
		if idleDur <= 0 {
			return
		}
		if idleTimer == nil {
			idleTimer = time.NewTimer(idleDur)
			idleCh = idleTimer.C
		} else {
			resetTimerGo122(idleTimer, idleDur)
		}
	}

	// Owned watcher goroutine (stopped and joined before ServeHTTP returns and before
	// clearClientWriteDeadline runs via LIFO defers):
	//  1. Promptly cancels upstream on client disconnect or explicit DELETE when
	//     propagate_cancel=true and [DONE] has not completed (even on non-deadline writers).
	//  2. Interrupts blocked real net/http Write/Flush via ResponseController.SetWriteDeadline
	//     on disconnect, DELETE, max_duration_timeout, or shutdown.
	stopWriteWatch := make(chan struct{})
	writeWatchDone := make(chan struct{})
	var stopWatchOnce sync.Once
	stopWatcher := func() {
		stopWatchOnce.Do(func() {
			close(stopWriteWatch)
			<-writeWatchDone
		})
	}
	defer stopWatcher()

	var initSSEReqDone <-chan struct{}
	if !clientGone {
		initSSEReqDone = reqCtx.Done()
	}
	go func(reqDone <-chan struct{}) {
		defer close(writeWatchDone)
		clientRawDone := r.Context().Done()
		upDone := upstreamCtx.Done()
		for {
			select {
			case <-stopWriteWatch:
				return
			case <-clientRawDone:
				if sawDone.Load() || d.propagateCancel {
					cancelUpstream()
				}
				setClientWriteDeadline(time.Unix(1, 0))
				return
			case <-reqDone:
				if r.Context().Err() != nil {
					if sawDone.Load() || d.propagateCancel {
						cancelUpstream()
					}
					setClientWriteDeadline(time.Unix(1, 0))
					return
				}
				if sawDone.Load() {
					// Ignore late explicit DELETE after [DONE]; keep watching raw disconnect and upstreamCtx.
					reqDone = nil
					continue
				}
				if d.propagateCancel {
					cancelUpstream()
					upDone = nil
				}
				setClientWriteDeadline(time.Now().Add(sseWriteAbortGrace))
				reqDone = nil
			case <-upDone:
				if sawDone.Load() {
					if d.shuttingDown.Load() {
						setClientWriteDeadline(time.Unix(1, 0))
					} else {
						setClientWriteDeadline(time.Now().Add(sseWriteAbortGrace))
					}
					return
				}
				if d.shuttingDown.Load() {
					setClientWriteDeadline(time.Unix(1, 0))
				} else {
					if errors.Is(upstreamCtx.Err(), context.DeadlineExceeded) && reqCtx.Err() == nil {
						writeAbortedByMaxDuration.Store(true)
					}
					setClientWriteDeadline(time.Now().Add(sseWriteAbortGrace))
				}
				return
			}
		}
	}(initSSEReqDone)

	var watchClient <-chan struct{}
	if !clientGone {
		watchClient = clientDone
	}

	handleClientWriteErr := func() bool {
		clientGone = true
		watchClient = nil
		if sawDone.Load() {
			cancelUpstream()
			closeStream("")
			return false
		}
		if writeAbortedByMaxDuration.Load() || (reqCtx.Err() == nil && errors.Is(upstreamCtx.Err(), context.DeadlineExceeded)) {
			stopTTFTTimer()
			stopIdleTimer()
			closeStream("timeout")
			rc.Finalize(lifecycle.StateMaxDurationTimeout)
			return false
		}
		if d.shuttingDown.Load() && errors.Is(upstreamCtx.Err(), context.Canceled) {
			stopTTFTTimer()
			stopIdleTimer()
			closeStream("")
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return false
		}
		clientCanceled.Store(true)
		if d.propagateCancel {
			stopTTFTTimer()
			stopIdleTimer()
			closeStream(cancelSource())
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return false
		}
		return true
	}

	flushClient := func() error {
		return respCtrl.Flush()
	}

	var lastClientTrailingNewlines int
	commitHeaders := func() bool {
		if headersCommitted || clientGone {
			return true
		}
		headersCommitted = true
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		if ferr := flushClient(); ferr != nil {
			return handleClientWriteErr()
		}
		return true
	}

	writeSSEError := func(code, msg string) {
		if clientGone {
			return
		}
		body, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"message":    msg,
				"type":       "stream_error",
				"code":       code,
				"request_id": reqID,
			},
		})
		prefix := ""
		if headersCommitted && lastClientTrailingNewlines < 2 {
			if lastClientTrailingNewlines == 0 {
				prefix = "\n\n"
			} else {
				prefix = "\n"
			}
		}
		_, _ = fmt.Fprintf(w, "%sevent: error\ndata: %s\n\n", prefix, body)
		lastClientTrailingNewlines = 2
		_ = flushClient()
	}

	writeClientLine := func(line []byte) bool {
		if _, werr := w.Write(line); werr != nil {
			return handleClientWriteErr()
		}
		lastClientTrailingNewlines = updateTrailingNewlines(lastClientTrailingNewlines, line)
		if ferr := flushClient(); ferr != nil {
			return handleClientWriteErr()
		}
		return true
	}

	failPreHeader := func(message string) {
		resetEvent()
		stopTTFTTimer()
		stopIdleTimer()
		if !upstreamSuccessRecorded && !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
		if clientGone {
			rc.Finalize(lifecycle.StateCanceledStreaming)
		} else {
			writeOpenAIError(w, http.StatusBadGateway, "upstream_stream_error", message, reqID)
			rc.Finalize(lifecycle.StateUpstreamError)
		}
		cancelUpstream()
		closeStream("")
	}

	abortEventTooLarge := func() {
		resetEvent()
		stopTTFTTimer()
		stopIdleTimer()
		if !upstreamSuccessRecorded && !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
		if clientGone {
			rc.Finalize(lifecycle.StateCanceledStreaming)
		} else if !headersCommitted {
			writeOpenAIError(w, http.StatusBadGateway, "upstream_stream_error", "upstream SSE event exceeds 1MiB limit", reqID)
			rc.Finalize(lifecycle.StateUpstreamError)
		} else {
			writeSSEError("upstream_stream_error", errSSELineTooLong.Error())
			rc.Finalize(lifecycle.StateUpstreamError)
		}
		cancelUpstream()
		closeStream("")
	}

	appendEventLine := func(line []byte) bool {
		if eventBytes+len(line) > maxSSELineBytes {
			abortEventTooLarge()
			return false
		}
		eventLines = append(eventLines, line)
		eventBytes += len(line)
		return true
	}

	finishErrorEvent := func(blankLine []byte, ensureBlank bool) {
		stopTTFTTimer()
		stopIdleTimer()
		if !upstreamSuccessRecorded && !d.shuttingDown.Load() {
			d.recordUpstreamFailure(0)
			probeResolved = true
		}
		if clientGone {
			rc.Finalize(lifecycle.StateCanceledStreaming)
			cancelUpstream()
			closeStream("")
			return
		}
		var buf bytes.Buffer
		if headersCommitted && lastClientTrailingNewlines < 2 {
			if lastClientTrailingNewlines == 0 {
				buf.WriteString("\n\n")
			} else {
				buf.WriteString("\n")
			}
		}
		for _, l := range eventLines {
			if p, ok := parseSSEDataPayload(l); ok && bytes.Equal(bytes.TrimSpace(p), []byte("[DONE]")) {
				continue
			}
			buf.Write(l)
		}
		if len(blankLine) > 0 {
			buf.Write(blankLine)
		}
		if ensureBlank {
			tail := lastClientTrailingNewlines
			for _, b := range buf.Bytes() {
				if b == '\n' {
					if tail < 2 {
						tail++
					}
				} else if b != '\r' {
					tail = 0
				}
			}
			if tail == 0 {
				buf.WriteString("\n\n")
			} else if tail == 1 {
				buf.WriteString("\n")
			}
		}
		out := buf.Bytes()
		if len(out) > 0 {
			if _, werr := w.Write(out); werr != nil {
				clientGone = true
				clientCanceled.Store(true)
				rc.Finalize(lifecycle.StateCanceledStreaming)
				cancelUpstream()
				closeStream("")
				return
			}
			for _, b := range out {
				if b == '\n' {
					if lastClientTrailingNewlines < 2 {
						lastClientTrailingNewlines++
					}
				} else if b != '\r' {
					lastClientTrailingNewlines = 0
				}
			}
			if ferr := flushClient(); ferr != nil {
				clientGone = true
				clientCanceled.Store(true)
				rc.Finalize(lifecycle.StateCanceledStreaming)
				cancelUpstream()
				closeStream("")
				return
			}
		}
		rc.Finalize(lifecycle.StateUpstreamError)
		cancelUpstream()
		closeStream("")
	}

	handleWatchClient := func() bool {
		if sawDone.Load() {
			if r.Context().Err() == nil {
				// A late explicit DELETE raced with [DONE] while the client is still connected.
				// Ignore the stale cancel and keep draining until EOF or client disconnect.
				watchClient = r.Context().Done()
				return false
			}
			// Client closed the connection normally after receiving [DONE].
			clientGone = true
			cancelUpstream()
			closeStream("")
			return true
		}
		isExplicit := explicitCanceled.Load() && r.Context().Err() == nil
		if isExplicit {
			resetEvent()
			if headersCommitted {
				writeSSEError("request_cancelled", "request cancelled via API")
			} else {
				writeOpenAIError(w, statusClientClosedRequest, "request_cancelled", "request cancelled via API", reqID)
			}
		}
		clientGone = true
		clientCanceled.Store(true)
		if d.propagateCancel {
			closeStream(cancelSource())
			rc.Finalize(lifecycle.StateCanceledStreaming)
			return true
		}
		watchClient = nil
		return false
	}

	// dispatchCompleteEvent processes the buffered SSE event block at a blank line or clean EOF.
	// Returns true when the streaming loop must exit immediately.
	dispatchCompleteEvent := func(blankLine []byte, atEOF bool) bool {
		if len(eventLines) == 0 {
			if len(blankLine) > 0 && headersCommitted && !clientGone {
				if !writeClientLine(blankLine) {
					return true
				}
			}
			return false
		}

		trimmedPayload := bytes.TrimSpace(eventDataBuf)
		isJSONErr := eventHasJSONError || isErrorJSONPayload(trimmedPayload)
		isErrEvent := eventType == "error" || isJSONErr

		if isErrEvent {
			if !eventHasNonEmptyData && !isJSONErr {
				// Header-only `event: error` ended with no data payload: drop the dangling
				// header while remembering we saw it if EOF follows without valid data.
				sawErrorEventHeader = true
				resetEvent()
				return false
			}
			if !headersCommitted {
				failPreHeader(string(trimmedPayload))
				return true
			}
			if len(blankLine) > 0 && eventBytes+len(blankLine) > maxSSELineBytes {
				abortEventTooLarge()
				return true
			}
			finishErrorEvent(blankLine, atEOF && len(blankLine) == 0)
			return true
		}

		if eventDataCount > 0 {
			sawErrorEventHeader = false
		}

		isDoneEvent := eventDataCount > 0 && bytes.Equal(trimmedPayload, []byte("[DONE]"))
		if isDoneEvent {
			if !headersCommitted {
				resetEvent()
				return false
			}
			if !clientGone {
				if watchClient != nil && reqCtx.Err() != nil {
					return handleWatchClient()
				}
				for _, l := range eventLines {
					if !writeClientLine(l) {
						return true
					}
					if clientGone {
						// Writing `data: [DONE]` itself failed under propagate_cancel=false:
						// do not finalize completed or write trailing blank lines; drain silently.
						resetEvent()
						return false
					}
				}
				sawDone.Store(true)
				stopTTFTTimer()
				if idleDur > 0 {
					armOrResetIdleTimer()
				}
				if !upstreamSuccessRecorded {
					d.recordUpstreamSuccess()
					probeResolved = true
					upstreamSuccessRecorded = true
				}
				rc.Finalize(lifecycle.StateCompleted)
				if len(blankLine) > 0 {
					if !writeClientLine(blankLine) {
						return true
					}
				}
			}
			resetEvent()
			return false
		}

		if up, comp := extractUsageTokens(trimmedPayload); up > 0 || comp > 0 {
			if up > 0 {
				usagePromptTokens.Store(up)
			}
			if comp > 0 {
				usageCompTokens.Store(comp)
			}
		}
		isJSONObj := len(trimmedPayload) > 0 && trimmedPayload[0] == '{'
		isToken := isContentTokenChunk(trimmedPayload)
		if isToken {
			if !upstreamSuccessRecorded {
				d.recordUpstreamSuccess()
				probeResolved = true
				upstreamSuccessRecorded = true
			}
			if !firstTokenSeen {
				firstTokenSeen = true
				stopTTFTTimer()
				if !clientGone {
					rc.MarkFirstToken()
				}
			}
		}
		if !headersCommitted && !clientGone && (isToken || isJSONObj) {
			if !commitHeaders() {
				return true
			}
		}
		if isToken {
			if !clientGone {
				rc.IncChunks()
			} else {
				drainedCompTokens.Add(1)
			}
		}
		if (firstTokenSeen || ttftDur <= 0) && (headersCommitted || (clientGone && (isToken || isJSONObj))) {
			armOrResetIdleTimer()
		}
		if headersCommitted && !clientGone {
			for _, l := range eventLines {
				if !writeClientLine(l) {
					return true
				}
				if clientGone {
					break
				}
			}
			if !clientGone && len(blankLine) > 0 {
				if !writeClientLine(blankLine) {
					return true
				}
			}
		}
		resetEvent()
		return false
	}

	for {
		select {
		case msg := <-lineCh:
			if sawDone.Load() {
				if msg.err != nil {
					return
				}
				continue
			}
			if len(msg.line) > 0 {
				trimmed := bytes.TrimRight(msg.line, "\r\n")
				if len(trimmed) == 0 {
					if dispatchCompleteEvent(msg.line, false) {
						return
					}
				} else {
					if payload, isData := parseSSEDataPayload(msg.line); isData {
						trimmedData := bytes.TrimSpace(payload)
						suppressDone := false
						if bytes.Equal(trimmedData, []byte("[DONE]")) {
							if eventType == "error" || eventHasJSONError {
								suppressDone = true
							} else if eventHasNonEmptyData && eventJSONTracker.closedObject() && isErrorJSONPayload(eventDataBuf) {
								eventHasJSONError = true
								suppressDone = true
							}
						}
						if suppressDone {
							if eventBytes+len(msg.line) > maxSSELineBytes {
								abortEventTooLarge()
								return
							}
							eventBytes += len(msg.line)
						} else {
							if !appendEventLine(msg.line) {
								return
							}
							if eventDataCount > 0 {
								eventDataBuf = append(eventDataBuf, '\n')
								eventJSONTracker.feed([]byte{'\n'})
							}
							eventDataBuf = append(eventDataBuf, payload...)
							eventJSONTracker.feed(payload)
							eventDataCount++
							if len(trimmedData) > 0 {
								eventHasNonEmptyData = true
							}
							if !headersCommitted {
								if eventType == "error" && eventHasNonEmptyData {
									failPreHeader(string(bytes.TrimSpace(eventDataBuf)))
									return
								}
								if eventJSONTracker.closedObject() && !eventCheckedClosedJSON {
									eventCheckedClosedJSON = true
									if isErrorJSONPayload(eventDataBuf) {
										failPreHeader(string(bytes.TrimSpace(eventDataBuf)))
										return
									}
								}
							}
						}
					} else {
						if !appendEventLine(msg.line) {
							return
						}
						if bytes.HasPrefix(trimmed, []byte("event:")) {
							eventType = strings.TrimSpace(string(trimmed[len("event:"):]))
							if eventType == "error" {
								sawErrorEventHeader = true
								if !headersCommitted && eventHasNonEmptyData {
									failPreHeader(string(bytes.TrimSpace(eventDataBuf)))
									return
								}
							}
						}
					}
				}
			}

			if msg.err != nil {
				if msg.err == io.EOF && len(eventLines) > 0 && dispatchCompleteEvent(nil, true) {
					return
				}
				if sawDone.Load() {
					return
				}
				if clientGone {
					rc.Finalize(lifecycle.StateCanceledStreaming)
					return
				}
				if watchClient != nil && reqCtx.Err() != nil {
					if handleWatchClient() {
						return
					}
					// propagate_cancel=false: client canceled during an upstream read error,
					// so finalize as canceled_streaming.
					rc.Finalize(lifecycle.StateCanceledStreaming)
					return
				}
				if d.shuttingDown.Load() && (errors.Is(upstreamCtx.Err(), context.Canceled) || reqCtx.Err() != nil) {
					rc.Finalize(lifecycle.StateCanceledStreaming)
					return
				}
				if msg.err == io.EOF {
					if sawErrorEventHeader {
						if !headersCommitted {
							writeOpenAIError(w, http.StatusBadGateway, "upstream_stream_error", "upstream emitted error event", reqID)
						} else {
							writeSSEError("upstream_stream_error", "upstream emitted error event")
						}
						if !upstreamSuccessRecorded && !d.shuttingDown.Load() {
							d.recordUpstreamFailure(0)
							probeResolved = true
						}
						rc.Finalize(lifecycle.StateUpstreamError)
						return
					}
					if !headersCommitted {
						if !d.shuttingDown.Load() {
							d.recordUpstreamFailure(0)
							probeResolved = true
						}
						rc.Finalize(lifecycle.StateUpstreamError)
						writeOpenAIError(w, http.StatusBadGateway, "upstream_empty_stream", "upstream closed before emitting data", reqID)
						return
					}
					// Headers were committed but upstream ended the HTTP response body without
					// emitting data: [DONE]. Align with cmd/inferbench: never mark truncated
					// streams as completed; emit one SSE error event (no fabricated [DONE]) and
					// finalize as StateUpstreamError.
					if !upstreamSuccessRecorded && !d.shuttingDown.Load() {
						d.recordUpstreamFailure(0)
						probeResolved = true
					}
					writeSSEError("upstream_truncated_stream", "upstream stream ended before [DONE]")
					rc.Finalize(lifecycle.StateUpstreamError)
					return
				}
				if errors.Is(upstreamCtx.Err(), context.DeadlineExceeded) {
					if !headersCommitted && !d.shuttingDown.Load() {
						d.recordUpstreamFailure(0)
						probeResolved = true
					}
					rc.Finalize(lifecycle.StateMaxDurationTimeout)
					if !headersCommitted {
						writeOpenAIError(w, http.StatusGatewayTimeout, "max_duration_timeout", "max request duration exceeded", reqID)
					} else {
						writeSSEError("max_duration_timeout", "max request duration exceeded")
					}
					return
				}
				if !headersCommitted && !d.shuttingDown.Load() {
					d.recordUpstreamFailure(0)
					probeResolved = true
				}
				rc.Finalize(lifecycle.StateUpstreamError)
				if !headersCommitted {
					writeOpenAIError(w, http.StatusBadGateway, "upstream_error", msg.err.Error(), reqID)
				} else {
					writeSSEError("upstream_stream_error", msg.err.Error())
				}
				return
			}

		case <-ttftCh:
			if sawDone.Load() {
				cancelUpstream()
				closeStream("")
				return
			}
			closeStream("timeout")
			if clientGone {
				rc.Finalize(lifecycle.StateCanceledStreaming)
				return
			}
			if !d.shuttingDown.Load() {
				d.recordUpstreamFailure(0)
				probeResolved = true
			}
			rc.Finalize(lifecycle.StateTTFTTimeout)
			if !headersCommitted {
				writeOpenAIError(w, http.StatusGatewayTimeout, "ttft_timeout", "time to first token timeout exceeded", reqID)
			} else {
				writeSSEError("ttft_timeout", "time to first token timeout exceeded")
			}
			return

		case <-idleCh:
			if sawDone.Load() {
				cancelUpstream()
				closeStream("")
				return
			}
			closeStream("timeout")
			if clientGone {
				rc.Finalize(lifecycle.StateCanceledStreaming)
				return
			}
			rc.Finalize(lifecycle.StateStreamIdleTimeout)
			writeSSEError("stream_idle_timeout", fmt.Sprintf("stream idle timeout exceeded (%dms)", d.timeouts.StreamIdleTimeoutMs))
			return

		case <-watchClient:
			if handleWatchClient() {
				return
			}
		}
	}
}

func writeOpenAIError(w http.ResponseWriter, status int, code, msg, reqID string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message":    msg,
			"type":       "server_error",
			"code":       code,
			"request_id": reqID,
		},
	})
}
