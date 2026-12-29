package ratelimit

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

var (
	// ErrRateLimited indicates a transient bucket shortage; callers may retry after Retry-After.
	ErrRateLimited = errors.New("rate limit exceeded")
	// ErrExceedsCapacity indicates the request's estimated token cost exceeds the bucket's TPM
	// capacity (or overflows int) and can never be satisfied by retrying.
	ErrExceedsCapacity = errors.New("estimated request tokens exceed tpm capacity")
)

// Option configures a Limiter at construction time.
type Option func(*Limiter)

// WithClock overrides the clock used for continuous bucket refill.
// Intended for deterministic unit tests.
func WithClock(now func() time.Time) Option {
	return func(l *Limiter) {
		if now != nil {
			l.now = now
		}
	}
}

// Snapshot captures the current token levels and capacities of both buckets.
type Snapshot struct {
	RPMTokens   float64
	RPMCapacity float64
	TPMTokens   float64
	TPMCapacity float64
}

// Limiter implements a two-phase Reserve & Reconcile RPM/TPM token-bucket rate limiter.
// A nil *Limiter represents a disabled limiter and always admits requests as a no-op.
type Limiter struct {
	mu sync.Mutex

	now        func() time.Time
	lastRefill time.Time

	rpmCap    float64
	rpmRate   float64 // requests per second
	rpmTokens float64

	tpmCap    float64
	tpmCapInt int
	tpmRate   float64 // tokens per second
	tpmTokens float64

	reserveCompletionCap int
}

// Reservation represents an admitted RPM+TPM token reservation.
// Call Reconcile once actual token usage is known, or Cancel if the request
// fails before dispatch. Both methods are idempotent and mutually exclusive
// (only the first call takes effect). A nil *Reservation is a valid no-op.
type Reservation struct {
	limiter        *Limiter
	reservedTokens int
	once           sync.Once
}

var noopReservation = &Reservation{}

// New creates a Limiter with continuous refill rates derived from rpm and tpm
// (capacity equals the respective per-minute limit).
func New(rpm, tpm, reserveCompletionCap int, opts ...Option) (*Limiter, error) {
	if rpm <= 0 {
		return nil, fmt.Errorf("ratelimit: rpm must be > 0, got %d", rpm)
	}
	if tpm <= 0 {
		return nil, fmt.Errorf("ratelimit: tpm must be > 0, got %d", tpm)
	}
	if reserveCompletionCap <= 0 {
		return nil, fmt.Errorf("ratelimit: reserve_completion_cap must be > 0, got %d", reserveCompletionCap)
	}
	if reserveCompletionCap >= tpm {
		return nil, fmt.Errorf("ratelimit: reserve_completion_cap (%d) must be < tpm (%d)", reserveCompletionCap, tpm)
	}

	l := &Limiter{
		now:                  time.Now,
		rpmCap:               float64(rpm),
		rpmRate:              float64(rpm) / 60.0,
		rpmTokens:            float64(rpm),
		tpmCap:               float64(tpm),
		tpmCapInt:            tpm,
		tpmRate:              float64(tpm) / 60.0,
		tpmTokens:            float64(tpm),
		reserveCompletionCap: reserveCompletionCap,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(l)
		}
	}
	l.lastRefill = l.now()
	return l, nil
}

// Reserve atomically reserves 1 RPM token and estPrompt + min(maxTokens, reserveCompletionCap)
// TPM tokens (using reserveCompletionCap when maxTokens <= 0).
// Returns (res, 0, nil) when admitted (a nil *Limiter returns a no-op reservation).
// Returns (nil, 0, ErrExceedsCapacity) when the estimated token cost exceeds tpm capacity
// or overflows signed int, without modifying either bucket.
// Returns (nil, retryAfter, ErrRateLimited) when either bucket temporarily lacks tokens,
// without modifying either bucket, with retryAfter indicating how long until both buckets
// would cover the request.
func (l *Limiter) Reserve(estPrompt, maxTokens int) (*Reservation, time.Duration, error) {
	if l == nil {
		return noopReservation, 0, nil
	}
	if estPrompt < 0 {
		estPrompt = 0
	}
	estComp := l.reserveCompletionCap
	if maxTokens > 0 && maxTokens < estComp {
		estComp = maxTokens
	}
	if estPrompt > math.MaxInt-estComp {
		return nil, 0, ErrExceedsCapacity
	}
	reservedTokens := estPrompt + estComp
	if reservedTokens > l.tpmCapInt {
		return nil, 0, ErrExceedsCapacity
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.refillLocked(l.now())

	needRPM := 1.0
	needTPM := float64(reservedTokens)
	if l.rpmTokens < needRPM || l.tpmTokens < needTPM {
		var waitSec float64
		if l.rpmTokens < needRPM {
			if w := (needRPM - l.rpmTokens) / l.rpmRate; w > waitSec {
				waitSec = w
			}
		}
		if l.tpmTokens < needTPM {
			if w := (needTPM - l.tpmTokens) / l.tpmRate; w > waitSec {
				waitSec = w
			}
		}
		return nil, clampRetryAfter(waitSec), ErrRateLimited
	}

	l.rpmTokens -= needRPM
	l.tpmTokens -= needTPM
	return &Reservation{
		limiter:        l,
		reservedTokens: reservedTokens,
	}, 0, nil
}

func clampRetryAfter(waitSec float64) time.Duration {
	if math.IsNaN(waitSec) || waitSec <= 0 {
		return time.Nanosecond
	}
	waitNanos := math.Ceil(waitSec * float64(time.Second))
	if math.IsNaN(waitNanos) || waitNanos <= 0 {
		return time.Nanosecond
	}
	if waitNanos >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(waitNanos)
}

// Snapshot returns the current refilled bucket balances and capacities.
func (l *Limiter) Snapshot() Snapshot {
	if l == nil {
		return Snapshot{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	l.refillLocked(l.now())
	return Snapshot{
		RPMTokens:   l.rpmTokens,
		RPMCapacity: l.rpmCap,
		TPMTokens:   l.tpmTokens,
		TPMCapacity: l.tpmCap,
	}
}

// ReservedTokens returns the number of TPM tokens initially reserved.
func (r *Reservation) ReservedTokens() int {
	if r == nil {
		return 0
	}
	return r.reservedTokens
}

// Reconcile adjusts the TPM bucket using actual prompt and completion token counts.
// Over-reserved tokens are refunded (clamped to +capacity); under-reserved extra
// consumption is debited (clamped to -capacity). The 1 RPM token remains consumed.
// Idempotent via sync.Once; subsequent Reconcile or Cancel calls are no-ops.
func (r *Reservation) Reconcile(actualPrompt, actualCompletion int) {
	if r == nil || r.limiter == nil {
		return
	}
	r.once.Do(func() {
		if actualPrompt < 0 {
			actualPrompt = 0
		}
		if actualCompletion < 0 {
			actualCompletion = 0
		}
		delta := float64(r.reservedTokens) - float64(actualPrompt) - float64(actualCompletion)

		l := r.limiter
		l.mu.Lock()
		defer l.mu.Unlock()

		l.refillLocked(l.now())
		l.tpmTokens += delta
		if l.tpmTokens > l.tpmCap {
			l.tpmTokens = l.tpmCap
		} else if l.tpmTokens < -l.tpmCap {
			l.tpmTokens = -l.tpmCap
		}
	})
}

// Cancel fully refunds both the 1 RPM token and all reserved TPM tokens
// (each clamped to its bucket capacity). Intended for pre-dispatch failures.
// Idempotent via sync.Once; subsequent Cancel or Reconcile calls are no-ops.
func (r *Reservation) Cancel() {
	if r == nil || r.limiter == nil {
		return
	}
	r.once.Do(func() {
		l := r.limiter
		l.mu.Lock()
		defer l.mu.Unlock()

		l.refillLocked(l.now())
		l.rpmTokens += 1.0
		if l.rpmTokens > l.rpmCap {
			l.rpmTokens = l.rpmCap
		}
		l.tpmTokens += float64(r.reservedTokens)
		if l.tpmTokens > l.tpmCap {
			l.tpmTokens = l.tpmCap
		}
	})
}

func (l *Limiter) refillLocked(now time.Time) {
	elapsed := now.Sub(l.lastRefill).Seconds()
	if elapsed <= 0 {
		if elapsed < 0 {
			l.lastRefill = now
		}
		return
	}
	l.rpmTokens += elapsed * l.rpmRate
	if l.rpmTokens > l.rpmCap {
		l.rpmTokens = l.rpmCap
	}
	l.tpmTokens += elapsed * l.tpmRate
	if l.tpmTokens > l.tpmCap {
		l.tpmTokens = l.tpmCap
	}
	l.lastRefill = now
}
