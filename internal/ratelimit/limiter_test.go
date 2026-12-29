package ratelimit

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func TestNewValidation(t *testing.T) {
	cases := []struct {
		name    string
		rpm     int
		tpm     int
		cap     int
		wantErr bool
	}{
		{name: "valid", rpm: 60, tpm: 6000, cap: 256, wantErr: false},
		{name: "cap_just_below_tpm", rpm: 60, tpm: 257, cap: 256, wantErr: false},
		{name: "cap_equals_tpm", rpm: 60, tpm: 256, cap: 256, wantErr: true},
		{name: "cap_exceeds_tpm", rpm: 60, tpm: 200, cap: 256, wantErr: true},
		{name: "zero_rpm", rpm: 0, tpm: 6000, cap: 256, wantErr: true},
		{name: "neg_rpm", rpm: -1, tpm: 6000, cap: 256, wantErr: true},
		{name: "zero_tpm", rpm: 60, tpm: 0, cap: 256, wantErr: true},
		{name: "neg_tpm", rpm: 60, tpm: -10, cap: 256, wantErr: true},
		{name: "zero_cap", rpm: 60, tpm: 6000, cap: 0, wantErr: true},
		{name: "neg_cap", rpm: 60, tpm: 6000, cap: -5, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l, err := New(tc.rpm, tc.tpm, tc.cap)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			snap := l.Snapshot()
			if snap.RPMTokens != float64(tc.rpm) || snap.TPMTokens != float64(tc.tpm) {
				t.Fatalf("expected full buckets (%d, %d), got %+v", tc.rpm, tc.tpm, snap)
			}
		})
	}
}

func TestNilLimiterAndReservationNoOp(t *testing.T) {
	var l *Limiter
	if snap := l.Snapshot(); snap != (Snapshot{}) {
		t.Fatalf("nil limiter snapshot=%+v, want zero", snap)
	}
	res, retryAfter, err := l.Reserve(1000, 500)
	if err != nil || retryAfter != 0 || res == nil {
		t.Fatalf("nil limiter Reserve=(%v, %v, %v), want (non-nil, 0, nil)", res, retryAfter, err)
	}
	if res.ReservedTokens() != 0 {
		t.Fatalf("noop reservation ReservedTokens=%d, want 0", res.ReservedTokens())
	}
	res.Reconcile(100, 200)
	res.Cancel()

	var nilRes *Reservation
	if nilRes.ReservedTokens() != 0 {
		t.Fatalf("nil reservation ReservedTokens=%d, want 0", nilRes.ReservedTokens())
	}
	nilRes.Reconcile(50, 50)
	nilRes.Cancel()

	// Concurrent no-op safety under -race.
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				r, ra, reserveErr := l.Reserve(100, 64)
				if reserveErr != nil || ra != 0 {
					t.Errorf("nil limiter failed to admit: ra=%v err=%v", ra, reserveErr)
				}
				if i%2 == 0 {
					r.Reconcile(10, 20)
				} else {
					r.Cancel()
				}
			}
		}()
	}
	wg.Wait()
}

func TestReserveTokenCalculation(t *testing.T) {
	cases := []struct {
		name         string
		estPrompt    int
		maxTokens    int
		cap          int
		wantReserved int
	}{
		{name: "max_tokens_zero_uses_cap", estPrompt: 100, maxTokens: 0, cap: 256, wantReserved: 356},
		{name: "max_tokens_negative_uses_cap", estPrompt: 100, maxTokens: -50, cap: 256, wantReserved: 356},
		{name: "max_tokens_below_cap", estPrompt: 100, maxTokens: 64, cap: 256, wantReserved: 164},
		{name: "max_tokens_equal_cap", estPrompt: 100, maxTokens: 256, cap: 256, wantReserved: 356},
		{name: "max_tokens_above_cap", estPrompt: 100, maxTokens: 1024, cap: 256, wantReserved: 356},
		{name: "negative_prompt_clamped", estPrompt: -20, maxTokens: 32, cap: 256, wantReserved: 32},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock(time.Unix(1000, 0))
			l, err := New(60, 10000, tc.cap, WithClock(clk.Now))
			if err != nil {
				t.Fatal(err)
			}
			res, ra, err := l.Reserve(tc.estPrompt, tc.maxTokens)
			if err != nil || ra != 0 {
				t.Fatalf("Reserve failed: ra=%v err=%v", ra, err)
			}
			if res.ReservedTokens() != tc.wantReserved {
				t.Fatalf("ReservedTokens=%d, want %d", res.ReservedTokens(), tc.wantReserved)
			}
			snap := l.Snapshot()
			if !almostEqual(snap.RPMTokens, 59, 1e-9) {
				t.Fatalf("RPMTokens=%v, want 59", snap.RPMTokens)
			}
			if !almostEqual(snap.TPMTokens, float64(10000-tc.wantReserved), 1e-9) {
				t.Fatalf("TPMTokens=%v, want %v", snap.TPMTokens, 10000-tc.wantReserved)
			}
		})
	}
}

func TestExceedsCapacityOverflowAndRetryAfterClamp(t *testing.T) {
	t.Run("exact_capacity_admitted_and_plus_one_rejected_without_retry_after", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		l, err := New(10, 500, 100, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}

		// estPrompt(401) + estComp(100) = 501 > 500 -> ErrExceedsCapacity, retryAfter=0, buckets untouched.
		res, ra, err := l.Reserve(401, 0)
		if !errors.Is(err, ErrExceedsCapacity) || res != nil || ra != 0 {
			t.Fatalf("Reserve(401, 0) = (%v, %v, %v), want (nil, 0, ErrExceedsCapacity)", res, ra, err)
		}
		snap := l.Snapshot()
		if snap.RPMTokens != 10 || snap.TPMTokens != 500 {
			t.Fatalf("buckets mutated on ErrExceedsCapacity: %+v", snap)
		}

		// estPrompt(400) + estComp(100) = 500 == tpm -> admitted!
		res, ra, err = l.Reserve(400, 0)
		if err != nil || ra != 0 || res == nil || res.ReservedTokens() != 500 {
			t.Fatalf("Reserve(400, 0) = (%v, %v, %v), want admitted 500", res, ra, err)
		}

		// Even when buckets are depleted, oversized request still returns ErrExceedsCapacity (not ErrRateLimited).
		res, ra, err = l.Reserve(450, 100)
		if !errors.Is(err, ErrExceedsCapacity) || res != nil || ra != 0 {
			t.Fatalf("oversized while depleted = (%v, %v, %v), want (nil, 0, ErrExceedsCapacity)", res, ra, err)
		}
	})

	t.Run("signed_int_overflow_rejected_and_reconcile_overflow_safe", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		l, err := New(10, 1000, 100, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}

		for _, estPrompt := range []int{math.MaxInt, math.MaxInt - 50, math.MaxInt - 1} {
			res, ra, err := l.Reserve(estPrompt, 0)
			if !errors.Is(err, ErrExceedsCapacity) || res != nil || ra != 0 {
				t.Fatalf("Reserve(%d, 0) = (%v, %v, %v), want (nil, 0, ErrExceedsCapacity)", estPrompt, res, ra, err)
			}
		}
		snap := l.Snapshot()
		if snap.RPMTokens != 10 || snap.TPMTokens != 1000 {
			t.Fatalf("overflow Reserve mutated buckets: %+v", snap)
		}

		// Reconcile with huge actual tokens must debit to -tpmCap (never wrap positive).
		res, _, err := l.Reserve(100, 100)
		if err != nil {
			t.Fatal(err)
		}
		res.Reconcile(math.MaxInt, math.MaxInt)
		snap = l.Snapshot()
		if !almostEqual(snap.TPMTokens, -1000, 1e-9) {
			t.Fatalf("Reconcile overflow produced tpm=%v, want -1000", snap.TPMTokens)
		}
	})

	t.Run("retry_after_clamped_to_max_int64", func(t *testing.T) {
		if got := clampRetryAfter(1e15); got != time.Duration(math.MaxInt64) {
			t.Fatalf("clampRetryAfter(1e15) = %v, want MaxInt64", got)
		}
		if got := clampRetryAfter(math.Inf(1)); got != time.Duration(math.MaxInt64) {
			t.Fatalf("clampRetryAfter(+Inf) = %v, want MaxInt64", got)
		}
		if got := clampRetryAfter(math.NaN()); got != time.Nanosecond {
			t.Fatalf("clampRetryAfter(NaN) = %v, want 1ns", got)
		}
		if got := clampRetryAfter(-5); got != time.Nanosecond {
			t.Fatalf("clampRetryAfter(-5) = %v, want 1ns", got)
		}

		// Exercise Reserve directly when waitSec * time.Second overflows int64.
		clk := newFakeClock(time.Unix(1000, 0))
		l, err := New(10, 1000, 100, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		l.tpmTokens = 0
		l.tpmRate = 1e-12 // 100 tokens / 1e-12 = 1e14s -> 1e23ns > MaxInt64
		res, ra, err := l.Reserve(0, 100)
		if !errors.Is(err, ErrRateLimited) || res != nil {
			t.Fatalf("expected ErrRateLimited, got (%v, %v, %v)", res, ra, err)
		}
		if ra != time.Duration(math.MaxInt64) {
			t.Fatalf("retryAfter=%v, want MaxInt64 (must not overflow to negative/1ns)", ra)
		}
	})
}

func TestAtomicReserveNoPartialDeduction(t *testing.T) {
	t.Run("tpm_fails_rpm_untouched", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		l, err := New(100, 500, 256, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = l.Reserve(300, 100) // reserves 400 -> rpm=99, tpm=100
		if err != nil {
			t.Fatalf("first Reserve should succeed, got %v", err)
		}
		res, ra, err := l.Reserve(100, 100) // needs 200 TPM, only 100 left
		if !errors.Is(err, ErrRateLimited) || res != nil || ra <= 0 {
			t.Fatalf("second Reserve=(%v, %v, %v), want (nil, >0, ErrRateLimited)", res, ra, err)
		}
		snap := l.Snapshot()
		if !almostEqual(snap.RPMTokens, 99, 1e-9) {
			t.Fatalf("RPM bucket was mutated on failed Reserve: got %v, want 99", snap.RPMTokens)
		}
		if !almostEqual(snap.TPMTokens, 100, 1e-9) {
			t.Fatalf("TPM bucket was mutated on failed Reserve: got %v, want 100", snap.TPMTokens)
		}
	})

	t.Run("rpm_fails_tpm_untouched", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		l, err := New(1, 100000, 256, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = l.Reserve(50, 50) // reserves 100 -> rpm=0, tpm=99900
		if err != nil {
			t.Fatalf("first Reserve should succeed, got %v", err)
		}
		res, ra, err := l.Reserve(50, 50) // needs 1 RPM, 0 left -> wait 60s
		if !errors.Is(err, ErrRateLimited) || res != nil {
			t.Fatalf("second Reserve should fail with ErrRateLimited: (%v, %v, %v)", res, ra, err)
		}
		if ra != 60*time.Second {
			t.Fatalf("retryAfter=%v, want 60s", ra)
		}
		snap := l.Snapshot()
		if !almostEqual(snap.RPMTokens, 0, 1e-9) {
			t.Fatalf("RPMTokens=%v, want 0", snap.RPMTokens)
		}
		if !almostEqual(snap.TPMTokens, 99900, 1e-9) {
			t.Fatalf("TPM bucket was mutated on failed Reserve: got %v, want 99900", snap.TPMTokens)
		}
	})

	t.Run("both_fail_returns_max_retry_after", func(t *testing.T) {
		clk := newFakeClock(time.Unix(1000, 0))
		// rpm=60 (1/s), tpm=600 (10/s)
		l, err := New(60, 600, 100, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		// Drain rpm to 0 and tpm to 0 (60 requests * 10 tokens each)
		for i := 0; i < 60; i++ {
			if _, _, err := l.Reserve(0, 10); err != nil {
				t.Fatalf("drain request %d failed: %v", i, err)
			}
		}
		// Next request needs 1 RPM (1s) and 50 TPM (5s) -> max is 5s
		_, ra, err := l.Reserve(0, 50)
		if !errors.Is(err, ErrRateLimited) {
			t.Fatalf("expected ErrRateLimited, got %v", err)
		}
		if ra != 5*time.Second {
			t.Fatalf("retryAfter=%v, want 5s", ra)
		}
	})
}

func TestContinuousRefillAndClockBehavior(t *testing.T) {
	clk := newFakeClock(time.Unix(2000, 0))
	// rpm=60 (1/s), tpm=6000 (100/s), cap=100
	l, err := New(60, 6000, 100, WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}

	// Consume 5950 TPM (leaves 50)
	if _, _, err := l.Reserve(5850, 100); err != nil {
		t.Fatalf("initial Reserve should succeed, got %v", err)
	}
	// Request needing 150 TPM has deficit 100 TPM -> 1s wait
	_, ra, err := l.Reserve(50, 100)
	if !errors.Is(err, ErrRateLimited) || ra != time.Second {
		t.Fatalf("expected ErrRateLimited with 1s retryAfter, got err=%v ra=%v", err, ra)
	}

	// Advance 999ms: still short by 0.1 TPM
	clk.Advance(999 * time.Millisecond)
	if _, _, err := l.Reserve(50, 100); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited 1ms before refill completes, got %v", err)
	}

	// Advance +1ms: exactly 150 TPM available -> admits
	clk.Advance(1 * time.Millisecond)
	if _, _, err := l.Reserve(50, 100); err != nil {
		t.Fatalf("expected admission after retryAfter elapsed, got %v", err)
	}

	// Large forward jump must clamp at capacity
	clk.Advance(10 * time.Minute)
	snap := l.Snapshot()
	if snap.RPMTokens != 60 || snap.TPMTokens != 6000 {
		t.Fatalf("tokens exceeded capacity after long idle: %+v", snap)
	}

	// Drain partially, step clock backward, verify no subtraction AND immediate forward refill.
	if _, _, err := l.Reserve(5900, 100); err != nil {
		t.Fatalf("drain Reserve failed: %v", err)
	}
	// Now rpm=59, tpm=0. Step backward by 30s -> must NOT subtract tokens, must re-anchor lastRefill.
	clk.Advance(-30 * time.Second)
	snap = l.Snapshot()
	if !almostEqual(snap.RPMTokens, 59, 1e-9) || !almostEqual(snap.TPMTokens, 0, 1e-9) {
		t.Fatalf("backward clock jump altered depleted tokens: %+v", snap)
	}
	// Advance forward by 2s (still 28s behind pre-jump timestamp) -> must immediately refill 2s worth!
	clk.Advance(2 * time.Second)
	snap = l.Snapshot()
	if !almostEqual(snap.RPMTokens, 60, 1e-9) || !almostEqual(snap.TPMTokens, 200, 1e-9) {
		t.Fatalf("forward tick after backward jump stalled refill: got %+v, want rpm=60 tpm=200", snap)
	}
}

func TestReconcileRefundDebitFloorAndCap(t *testing.T) {
	t.Run("refund_over_reservation_keeps_rpm_consumed", func(t *testing.T) {
		clk := newFakeClock(time.Unix(3000, 0))
		l, err := New(10, 1000, 200, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		res, _, err := l.Reserve(100, 200) // reserves 300 -> rpm=9, tpm=700
		if err != nil {
			t.Fatalf("Reserve failed: %v", err)
		}
		res.Reconcile(100, 50) // actual 150 -> refunds 150 -> tpm=850, rpm still 9
		snap := l.Snapshot()
		if !almostEqual(snap.RPMTokens, 9, 1e-9) {
			t.Fatalf("RPMTokens=%v, want 9", snap.RPMTokens)
		}
		if !almostEqual(snap.TPMTokens, 850, 1e-9) {
			t.Fatalf("TPMTokens=%v, want 850", snap.TPMTokens)
		}
	})

	t.Run("debit_extra_clamped_to_negative_capacity", func(t *testing.T) {
		clk := newFakeClock(time.Unix(3000, 0))
		// tpm=200 (refill 200/60 per sec), cap=50
		l, err := New(60, 200, 50, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		res, _, err := l.Reserve(0, 50) // tpm=150
		if err != nil {
			t.Fatalf("Reserve failed: %v", err)
		}
		// Actual consumption way larger than capacity -> floor at -200
		res.Reconcile(0, 10000)
		snap := l.Snapshot()
		if !almostEqual(snap.TPMTokens, -200, 1e-9) {
			t.Fatalf("TPMTokens=%v, want -200 (floor -capacity)", snap.TPMTokens)
		}

		// Subsequent request requiring 50 needs 250 tokens -> 75s
		_, ra, err := l.Reserve(0, 50)
		if !errors.Is(err, ErrRateLimited) || ra != 75*time.Second {
			t.Fatalf("expected ErrRateLimited with 75s retryAfter, got err=%v ra=%v", err, ra)
		}
		clk.Advance(75 * time.Second)
		if _, _, err := l.Reserve(0, 50); err != nil {
			t.Fatalf("expected admission after debt refilled, got %v", err)
		}
	})

	t.Run("refund_after_refill_never_exceeds_capacity", func(t *testing.T) {
		clk := newFakeClock(time.Unix(3000, 0))
		l, err := New(10, 500, 200, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		res, _, err := l.Reserve(100, 200)
		if err != nil {
			t.Fatalf("Reserve failed: %v", err)
		}
		clk.Advance(2 * time.Minute) // bucket already back to 500
		res.Reconcile(0, 0)          // +300 refund must clamp at 500
		snap := l.Snapshot()
		if snap.TPMTokens != 500 {
			t.Fatalf("TPMTokens=%v, want 500", snap.TPMTokens)
		}
	})
}

func TestCancelAndIdempotency(t *testing.T) {
	clk := newFakeClock(time.Unix(4000, 0))
	l, err := New(10, 1000, 200, WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}

	// Cancel refunds both RPM and TPM; repeated Cancel/Reconcile are no-ops.
	r1, _, err := l.Reserve(100, 150) // rpm=9, tpm=750
	if err != nil {
		t.Fatalf("r1 Reserve failed: %v", err)
	}
	r2, _, err := l.Reserve(100, 150) // rpm=8, tpm=500
	if err != nil {
		t.Fatalf("r2 Reserve failed: %v", err)
	}

	r1.Cancel()
	r1.Cancel()           // must NOT double-refund
	r1.Reconcile(100, 50) // must NOT adjust after Cancel
	snap := l.Snapshot()
	if !almostEqual(snap.RPMTokens, 9, 1e-9) || !almostEqual(snap.TPMTokens, 750, 1e-9) {
		t.Fatalf("after r1 Cancel x2 + Reconcile: got %+v, want rpm=9 tpm=750", snap)
	}

	// Reconcile then Cancel (defer pattern): Cancel must be a no-op.
	r2.Reconcile(100, 50) // actual=150, reserved=250 -> +100 TPM, RPM stays 9
	r2.Reconcile(0, 0)    // must NOT double-refund
	r2.Cancel()           // must NOT refund RPM or TPM after Reconcile
	snap = l.Snapshot()
	if !almostEqual(snap.RPMTokens, 9, 1e-9) || !almostEqual(snap.TPMTokens, 850, 1e-9) {
		t.Fatalf("after r2 Reconcile x2 + Cancel: got %+v, want rpm=9 tpm=850", snap)
	}
}

func TestConcurrentHammerRaceAndInvariants(t *testing.T) {
	t.Run("64_goroutines_exact_no_double_refund", func(t *testing.T) {
		clk := newFakeClock(time.Unix(5000, 0))
		// Frozen clock so accounting is exact!
		const (
			rpmCap = 64
			tpmCap = 6400
			capTok = 100
		)
		l, err := New(rpmCap, tpmCap, capTok, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}

		var (
			admittedReconciled atomic.Int64
			wg                 sync.WaitGroup
		)
		for g := 0; g < 64; g++ {
			g := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, _, err := l.Reserve(0, 100) // reserves 100
				if err != nil {
					t.Errorf("goroutine %d failed to reserve: %v", g, err)
					return
				}
				var inner sync.WaitGroup
				if g%2 == 0 {
					admittedReconciled.Add(1)
					for k := 0; k < 4; k++ {
						inner.Add(1)
						go func() {
							defer inner.Done()
							res.Reconcile(20, 30) // actual=50
						}()
					}
					inner.Wait()
					res.Cancel() // must be a no-op after Reconcile
				} else {
					for k := 0; k < 4; k++ {
						inner.Add(1)
						go func() {
							defer inner.Done()
							res.Cancel() // full refund
						}()
					}
					inner.Wait()
					res.Reconcile(100, 100) // must be a no-op after Cancel
				}
			}()
		}
		wg.Wait()

		// 32 reconciled (each consumes 1 RPM + 50 TPM), 32 canceled (each consumes 0 RPM + 0 TPM).
		if got := admittedReconciled.Load(); got != 32 {
			t.Fatalf("admittedReconciled=%d, want 32", got)
		}
		snap := l.Snapshot()
		wantRPM := float64(rpmCap - 32)
		wantTPM := float64(tpmCap - 32*50)
		if !almostEqual(snap.RPMTokens, wantRPM, 1e-9) || !almostEqual(snap.TPMTokens, wantTPM, 1e-9) {
			t.Fatalf("accounting mismatch: got %+v, want rpm=%v tpm=%v", snap, wantRPM, wantTPM)
		}
	})

	t.Run("simultaneous_reconcile_vs_cancel_on_same_reservation", func(t *testing.T) {
		clk := newFakeClock(time.Unix(5500, 0))
		const (
			n      = 128
			rpmCap = n
			tpmCap = n * 200
			capTok = 100
		)
		l, err := New(rpmCap, tpmCap, capTok, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}

		var outer sync.WaitGroup
		for i := 0; i < n; i++ {
			outer.Add(1)
			go func() {
				defer outer.Done()
				res, _, err := l.Reserve(50, 100) // reserves 150
				if err != nil {
					t.Errorf("Reserve failed: %v", err)
					return
				}
				// Barrier so Reconcile and Cancel race simultaneously on the exact same Reservation.
				start := make(chan struct{})
				var inner sync.WaitGroup
				for k := 0; k < 4; k++ {
					inner.Add(2)
					go func() {
						defer inner.Done()
						<-start
						res.Reconcile(20, 30) // if winner: 1 RPM + 50 TPM net
					}()
					go func() {
						defer inner.Done()
						<-start
						res.Cancel() // if winner: 0 RPM + 0 TPM net
					}()
				}
				close(start)
				inner.Wait()
			}()
		}
		outer.Wait()

		// For every reservation, EITHER Reconcile won (1 RPM, 50 TPM) OR Cancel won (0 RPM, 0 TPM).
		// Therefore net TPM consumed MUST equal exactly 50 * (net RPM consumed).
		snap := l.Snapshot()
		rpmConsumed := snap.RPMCapacity - snap.RPMTokens
		tpmConsumed := snap.TPMCapacity - snap.TPMTokens
		if rpmConsumed < -1e-9 || rpmConsumed > float64(n)+1e-9 {
			t.Fatalf("rpmConsumed=%v out of [0, %d]", rpmConsumed, n)
		}
		roundedRPM := math.Round(rpmConsumed)
		if !almostEqual(rpmConsumed, roundedRPM, 1e-9) {
			t.Fatalf("rpmConsumed=%v is not an exact integer", rpmConsumed)
		}
		if !almostEqual(tpmConsumed, roundedRPM*50, 1e-9) {
			t.Fatalf("Reconcile/Cancel split-brain detected: rpmConsumed=%v tpmConsumed=%v (want %v)",
				rpmConsumed, tpmConsumed, roundedRPM*50)
		}
	})

	t.Run("64_goroutines_live_clock_bounds", func(t *testing.T) {
		const (
			rpmCap = 120
			tpmCap = 12000
		)
		l, err := New(rpmCap, tpmCap, 128)
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		for g := 0; g < 64; g++ {
			g := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					res, ra, err := l.Reserve(50+(i%50), (i%3)*64)
					if err == nil {
						switch (g + i) % 3 {
						case 0:
							res.Reconcile(20, 10) // refund
							res.Reconcile(0, 0)   // idempotent
						case 1:
							res.Reconcile(100, 300) // extra debit
							res.Cancel()            // no-op after reconcile
						case 2:
							res.Cancel() // full refund
							res.Cancel() // idempotent
						}
					} else if !errors.Is(err, ErrRateLimited) || ra <= 0 {
						t.Errorf("unexpected rejection: err=%v retryAfter=%v", err, ra)
					}

					snap := l.Snapshot()
					if snap.RPMTokens > snap.RPMCapacity+1e-9 {
						t.Errorf("RPM exceeded capacity: %+v", snap)
					}
					if snap.RPMTokens < -1e-9 {
						t.Errorf("RPM dropped below 0: %+v", snap)
					}
					if snap.TPMTokens > snap.TPMCapacity+1e-9 {
						t.Errorf("TPM exceeded capacity: %+v", snap)
					}
					if snap.TPMTokens < -snap.TPMCapacity-1e-9 {
						t.Errorf("TPM dropped below -capacity: %+v", snap)
					}
				}
			}()
		}
		wg.Wait()
	})
}
