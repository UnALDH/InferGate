package lifecycle

import (
	"sync"
	"sync/atomic"
	"time"
)

// State represents the 13-state request lifecycle (3 active + 10 terminal).
type State int32

const (
	// Active states (3)
	StateArrived State = iota
	StateQueued
	StateRunning

	// Terminal states (10)
	StateRejectedRateLimit
	StateRejectedQueueFull
	StateQueueTimeout
	StateCanceledInQueue
	StateTTFTTimeout
	StateStreamIdleTimeout
	StateMaxDurationTimeout
	StateCanceledStreaming
	StateUpstreamError
	StateCompleted
)

func (s State) IsTerminal() bool {
	return s >= StateRejectedRateLimit && s <= StateCompleted
}

func (s State) String() string {
	switch s {
	case StateArrived:
		return "arrived"
	case StateQueued:
		return "queued"
	case StateRunning:
		return "running"
	case StateRejectedRateLimit:
		return "rejected_ratelimit"
	case StateRejectedQueueFull:
		return "rejected_queue_full"
	case StateQueueTimeout:
		return "queue_timeout"
	case StateCanceledInQueue:
		return "canceled_in_queue"
	case StateTTFTTimeout:
		return "ttft_timeout"
	case StateStreamIdleTimeout:
		return "stream_idle_timeout"
	case StateMaxDurationTimeout:
		return "max_duration_timeout"
	case StateCanceledStreaming:
		return "canceled_streaming"
	case StateUpstreamError:
		return "upstream_error"
	case StateCompleted:
		return "completed"
	default:
		return "unknown"
	}
}

type RequestContext struct {
	ID string

	state        atomic.Int32
	finalizeOnce sync.Once

	tsMu         sync.RWMutex
	arrivedAt    time.Time
	queuedAt     time.Time
	dispatchedAt time.Time
	firstTokenAt time.Time
	lastTokenAt  time.Time
	finishedAt   time.Time

	chunks atomic.Int64

	onFinalize func(*RequestContext)
}

func NewRequestContext(id string, onFinalize func(*RequestContext)) *RequestContext {
	rc := &RequestContext{
		ID:         id,
		arrivedAt:  time.Now(),
		onFinalize: onFinalize,
	}
	rc.state.Store(int32(StateArrived))
	return rc
}

func (r *RequestContext) State() State {
	return State(r.state.Load())
}

func (r *RequestContext) ArrivedAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.arrivedAt
}

func (r *RequestContext) QueuedAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.queuedAt
}

func (r *RequestContext) DispatchedAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.dispatchedAt
}

func (r *RequestContext) FirstTokenAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.firstTokenAt
}

func (r *RequestContext) LastTokenAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.lastTokenAt
}

func (r *RequestContext) FinishedAt() time.Time {
	r.tsMu.RLock()
	defer r.tsMu.RUnlock()
	return r.finishedAt
}

// MarkQueued transitions Arrived -> Queued via CAS.
func (r *RequestContext) MarkQueued() bool {
	r.tsMu.Lock()
	defer r.tsMu.Unlock()
	if r.state.CompareAndSwap(int32(StateArrived), int32(StateQueued)) {
		r.queuedAt = time.Now()
		return true
	}
	return false
}

// MarkQueuedAt transitions Arrived -> Queued recording the exact enqueue timestamp.
func (r *RequestContext) MarkQueuedAt(at time.Time) bool {
	r.tsMu.Lock()
	defer r.tsMu.Unlock()
	if r.state.CompareAndSwap(int32(StateArrived), int32(StateQueued)) {
		r.queuedAt = at
		return true
	}
	return false
}

// MarkRunning transitions Arrived|Queued -> Running via CAS.
func (r *RequestContext) MarkRunning() bool {
	r.tsMu.Lock()
	defer r.tsMu.Unlock()
	for {
		cur := State(r.state.Load())
		if cur.IsTerminal() {
			return false
		}
		if cur == StateRunning {
			return true
		}
		if r.state.CompareAndSwap(int32(cur), int32(StateRunning)) {
			r.dispatchedAt = time.Now()
			return true
		}
	}
}

// MarkFirstToken records TTFT once when the first non-empty SSE data chunk arrives.
// No-op if the request has already reached a terminal state or was already marked.
func (r *RequestContext) MarkFirstToken() {
	r.tsMu.Lock()
	defer r.tsMu.Unlock()
	if State(r.state.Load()).IsTerminal() || !r.firstTokenAt.IsZero() {
		return
	}
	now := time.Now()
	r.firstTokenAt = now
	if r.lastTokenAt.IsZero() || r.lastTokenAt.Before(now) {
		r.lastTokenAt = now
	}
}

// IncChunks increments the content token chunk counter and updates LastTokenAt.
// No-op if the request has already reached a terminal state, returning the frozen count.
func (r *RequestContext) IncChunks() int64 {
	r.tsMu.Lock()
	defer r.tsMu.Unlock()
	if State(r.state.Load()).IsTerminal() {
		return r.chunks.Load()
	}
	now := time.Now()
	if r.lastTokenAt.IsZero() || !now.Before(r.lastTokenAt) {
		r.lastTokenAt = now
	}
	return r.chunks.Add(1)
}

func (r *RequestContext) Chunks() int64 {
	return r.chunks.Load()
}

// Finalize atomically transitions the request to a terminal state at most once.
// Returns true only for the winning caller.
func (r *RequestContext) Finalize(term State) bool {
	if !term.IsTerminal() {
		panic("lifecycle.Finalize called with non-terminal state: " + term.String())
	}
	won := false
	r.finalizeOnce.Do(func() {
		r.tsMu.Lock()
		r.finishedAt = time.Now()
		r.state.Store(int32(term))
		r.tsMu.Unlock()
		won = true
		if r.onFinalize != nil {
			r.onFinalize(r)
		}
	})
	return won
}

func (r *RequestContext) TerminalState() State {
	cur := State(r.state.Load())
	if cur.IsTerminal() {
		return cur
	}
	return StateArrived
}

func clampNonNegative(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

func (r *RequestContext) QueueWait() time.Duration {
	r.tsMu.RLock()
	queued := r.queuedAt
	dispatched := r.dispatchedAt
	finished := r.finishedAt
	r.tsMu.RUnlock()

	if queued.IsZero() {
		return 0
	}
	if !dispatched.IsZero() {
		return clampNonNegative(dispatched.Sub(queued))
	}
	if !finished.IsZero() {
		return clampNonNegative(finished.Sub(queued))
	}
	return 0
}

func (r *RequestContext) TTFT() time.Duration {
	r.tsMu.RLock()
	arrived := r.arrivedAt
	first := r.firstTokenAt
	r.tsMu.RUnlock()

	if first.IsZero() {
		return 0
	}
	return clampNonNegative(first.Sub(arrived))
}

func (r *RequestContext) UpstreamTTFT() time.Duration {
	r.tsMu.RLock()
	dispatched := r.dispatchedAt
	first := r.firstTokenAt
	r.tsMu.RUnlock()

	if first.IsZero() || dispatched.IsZero() {
		return 0
	}
	return clampNonNegative(first.Sub(dispatched))
}

func (r *RequestContext) TPOT() time.Duration {
	r.tsMu.RLock()
	n := r.chunks.Load()
	first := r.firstTokenAt
	last := r.lastTokenAt
	r.tsMu.RUnlock()

	if n <= 1 || first.IsZero() || last.IsZero() {
		return 0
	}
	d := clampNonNegative(last.Sub(first))
	return d / time.Duration(n-1)
}

func (r *RequestContext) E2E() time.Duration {
	r.tsMu.RLock()
	arrived := r.arrivedAt
	finished := r.finishedAt
	r.tsMu.RUnlock()

	if finished.IsZero() {
		return 0
	}
	return clampNonNegative(finished.Sub(arrived))
}
