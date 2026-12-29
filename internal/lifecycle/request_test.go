package lifecycle

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestThirteenStatesCount(t *testing.T) {
	active := 0
	terminal := 0
	for s := StateArrived; s <= StateCompleted; s++ {
		if s.IsTerminal() {
			terminal++
		} else {
			active++
		}
		if s.String() == "unknown" {
			t.Fatalf("state %d missing string name", s)
		}
	}
	if active != 3 || terminal != 10 {
		t.Fatalf("expected 3 active + 10 terminal states, got %d + %d", active, terminal)
	}
}

func TestFinalizeSingleWinnerUnderRace(t *testing.T) {
	var finalizedCount atomic.Int64
	rc := NewRequestContext("req-race", func(_ *RequestContext) {
		finalizedCount.Add(1)
	})
	rc.MarkQueued()
	rc.MarkRunning()

	var wins atomic.Int64
	var wg sync.WaitGroup
	terms := []State{StateCompleted, StateCanceledStreaming, StateStreamIdleTimeout, StateUpstreamError}
	for i := 0; i < 64; i++ {
		wg.Add(1)
		term := terms[i%len(terms)]
		go func() {
			defer wg.Done()
			if rc.Finalize(term) {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()

	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 winning Finalize, got %d", wins.Load())
	}
	if finalizedCount.Load() != 1 {
		t.Fatalf("expected onFinalize callback exactly once, got %d", finalizedCount.Load())
	}
	if rc.MarkRunning() {
		t.Fatal("must not transition back to Running after terminal state")
	}
}

func TestLatencyCalculations(t *testing.T) {
	rc := NewRequestContext("req-lat", nil)
	rc.arrivedAt = time.Unix(100, 0)
	rc.queuedAt = time.Unix(100, 0)
	rc.dispatchedAt = time.Unix(100, int64(50*time.Millisecond))
	rc.firstTokenAt = time.Unix(100, int64(150*time.Millisecond))
	rc.lastTokenAt = time.Unix(100, int64(250*time.Millisecond))
	rc.chunks.Store(6)
	rc.finishedAt = time.Unix(100, int64(250*time.Millisecond))

	if rc.QueueWait() != 50*time.Millisecond {
		t.Fatalf("QueueWait mismatch: %v", rc.QueueWait())
	}
	if rc.TTFT() != 150*time.Millisecond {
		t.Fatalf("TTFT mismatch: %v", rc.TTFT())
	}
	if rc.UpstreamTTFT() != 100*time.Millisecond {
		t.Fatalf("UpstreamTTFT mismatch: %v", rc.UpstreamTTFT())
	}
	if rc.TPOT() != 20*time.Millisecond {
		t.Fatalf("TPOT mismatch: %v", rc.TPOT())
	}
	if rc.E2E() != 250*time.Millisecond {
		t.Fatalf("E2E mismatch: %v", rc.E2E())
	}
}

// Regression test for Task 2: TPOT must use LastTokenAt - FirstTokenAt, NOT FinishedAt - FirstTokenAt,
// so idle pauses or post-token finalization delays never inflate TPOT.
func TestTPOTUsesLastTokenAtNotFinishedAt(t *testing.T) {
	rc := NewRequestContext("req-tpot-idle", nil)
	rc.arrivedAt = time.Unix(100, 0)
	rc.dispatchedAt = time.Unix(100, 0)
	rc.firstTokenAt = time.Unix(100, int64(100*time.Millisecond))
	rc.lastTokenAt = time.Unix(100, int64(300*time.Millisecond))
	rc.chunks.Store(11)                                                        // 10 intervals -> 200ms / 10 = 20ms
	rc.finishedAt = time.Unix(100, int64(15*time.Second+300*time.Millisecond)) // 15s idle stall

	got := rc.TPOT()
	if got != 20*time.Millisecond {
		t.Fatalf("expected TPOT=20ms using LastTokenAt, got %v (polluted by FinishedAt)", got)
	}
}

// Regression test for Task 3 + P2 #3: concurrent MarkQueued/MarkQueuedAt/MarkRunning/
// MarkFirstToken/IncChunks/Finalize and cross-goroutine latency reads must be race-free,
// never yield negative latencies, and freeze all fields once Finalize commits.
func TestLifecycleTimestampConcurrentReadsAndWritesRaceFree(t *testing.T) {
	type snap struct {
		state        State
		queuedAt     time.Time
		dispatchedAt time.Time
		firstTokenAt time.Time
		lastTokenAt  time.Time
		finishedAt   time.Time
		chunks       int64
		queueWait    time.Duration
		ttft         time.Duration
		upstreamTTFT time.Duration
		tpot         time.Duration
		e2e          time.Duration
	}
	capture := func(r *RequestContext) snap {
		return snap{
			state:        r.TerminalState(),
			queuedAt:     r.QueuedAt(),
			dispatchedAt: r.DispatchedAt(),
			firstTokenAt: r.FirstTokenAt(),
			lastTokenAt:  r.LastTokenAt(),
			finishedAt:   r.FinishedAt(),
			chunks:       r.Chunks(),
			queueWait:    r.QueueWait(),
			ttft:         r.TTFT(),
			upstreamTTFT: r.UpstreamTTFT(),
			tpot:         r.TPOT(),
			e2e:          r.E2E(),
		}
	}
	checkNonNeg := func(t *testing.T, label string, r *RequestContext) {
		t.Helper()
		if d := r.QueueWait(); d < 0 {
			t.Errorf("%s: negative QueueWait=%v", label, d)
		}
		if d := r.TTFT(); d < 0 {
			t.Errorf("%s: negative TTFT=%v", label, d)
		}
		if d := r.UpstreamTTFT(); d < 0 {
			t.Errorf("%s: negative UpstreamTTFT=%v", label, d)
		}
		if d := r.TPOT(); d < 0 {
			t.Errorf("%s: negative TPOT=%v", label, d)
		}
		if d := r.E2E(); d < 0 {
			t.Errorf("%s: negative E2E=%v", label, d)
		}
		if c := r.Chunks(); c < 0 {
			t.Errorf("%s: negative Chunks=%d", label, c)
		}
	}

	for iter := 0; iter < 100; iter++ {
		var onFinalizeSnap snap
		var onFinalizeCalled atomic.Bool
		rc := NewRequestContext("req-concurrent", func(final *RequestContext) {
			checkNonNeg(t, "onFinalize", final)
			onFinalizeSnap = capture(final)
			onFinalizeCalled.Store(true)
		})

		var wg sync.WaitGroup
		wg.Add(7)
		go func() {
			defer wg.Done()
			rc.MarkQueuedAt(time.Now())
		}()
		go func() {
			defer wg.Done()
			rc.MarkQueued()
		}()
		go func() {
			defer wg.Done()
			rc.MarkRunning()
		}()
		go func() {
			defer wg.Done()
			rc.MarkFirstToken()
			for i := 0; i < 5; i++ {
				rc.IncChunks()
			}
		}()
		go func() {
			defer wg.Done()
			rc.Finalize(StateCompleted)
		}()
		go func() {
			defer wg.Done()
			rc.Finalize(StateCanceledStreaming)
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				_ = rc.State()
				_ = rc.ArrivedAt()
				_ = rc.QueuedAt()
				_ = rc.DispatchedAt()
				_ = rc.FirstTokenAt()
				_ = rc.LastTokenAt()
				_ = rc.FinishedAt()
				checkNonNeg(t, "reader", rc)
			}
		}()
		wg.Wait()

		if !onFinalizeCalled.Load() {
			t.Fatalf("iter %d: onFinalize was not invoked", iter)
		}

		// Explicit post-Finalize mutation attempts must all be no-ops.
		if rc.MarkQueued() || rc.MarkQueuedAt(time.Now()) || rc.MarkRunning() {
			t.Fatalf("iter %d: active transition succeeded after Finalize", iter)
		}
		rc.MarkFirstToken()
		rc.IncChunks()
		if rc.Finalize(StateUpstreamError) {
			t.Fatalf("iter %d: second Finalize won", iter)
		}

		after := capture(rc)
		if after != onFinalizeSnap {
			t.Fatalf("iter %d: post-Finalize mutation detected:\nonFinalize=%+v\nafter     =%+v", iter, onFinalizeSnap, after)
		}
	}
}

func TestPostFinalizeImmutabilityAndNegativeDurationClamping(t *testing.T) {
	t.Run("post_finalize_rejects_token_and_chunk_mutations", func(t *testing.T) {
		rc := NewRequestContext("req-frozen", nil)
		rc.MarkRunning()
		rc.MarkFirstToken()
		if n := rc.IncChunks(); n != 1 {
			t.Fatalf("first IncChunks=%d, want 1", n)
		}
		firstBefore := rc.FirstTokenAt()
		lastBefore := rc.LastTokenAt()
		if !rc.Finalize(StateCompleted) {
			t.Fatal("Finalize should win")
		}

		time.Sleep(2 * time.Millisecond)
		rc.MarkFirstToken()
		if n := rc.IncChunks(); n != 1 {
			t.Fatalf("post-Finalize IncChunks=%d, want frozen 1", n)
		}
		if !rc.FirstTokenAt().Equal(firstBefore) {
			t.Fatalf("FirstTokenAt mutated after Finalize: %v -> %v", firstBefore, rc.FirstTokenAt())
		}
		if !rc.LastTokenAt().Equal(lastBefore) {
			t.Fatalf("LastTokenAt mutated after Finalize: %v -> %v", lastBefore, rc.LastTokenAt())
		}

		// Also check finalizing before any token: MarkFirstToken after Finalize must leave it zero.
		rc2 := NewRequestContext("req-frozen-zero", nil)
		rc2.Finalize(StateCanceledInQueue)
		rc2.MarkFirstToken()
		rc2.IncChunks()
		if !rc2.FirstTokenAt().IsZero() || !rc2.LastTokenAt().IsZero() || rc2.Chunks() != 0 {
			t.Fatalf("post-Finalize mutated zero token fields: first=%v last=%v chunks=%d",
				rc2.FirstTokenAt(), rc2.LastTokenAt(), rc2.Chunks())
		}
	})

	t.Run("inverted_timestamps_clamped_to_zero", func(t *testing.T) {
		base := time.Unix(1000, 0)
		rc := NewRequestContext("req-inverted", nil)
		rc.arrivedAt = base.Add(100 * time.Millisecond)
		rc.queuedAt = base.Add(200 * time.Millisecond)
		rc.dispatchedAt = base.Add(150 * time.Millisecond) // < queuedAt
		rc.firstTokenAt = base.Add(50 * time.Millisecond)  // < arrivedAt & < dispatchedAt
		rc.lastTokenAt = base.Add(25 * time.Millisecond)   // < firstTokenAt
		rc.finishedAt = base.Add(10 * time.Millisecond)    // < arrivedAt & < queuedAt
		rc.chunks.Store(4)

		if got := rc.QueueWait(); got != 0 {
			t.Fatalf("inverted QueueWait=%v, want 0", got)
		}
		if got := rc.TTFT(); got != 0 {
			t.Fatalf("inverted TTFT=%v, want 0", got)
		}
		if got := rc.UpstreamTTFT(); got != 0 {
			t.Fatalf("inverted UpstreamTTFT=%v, want 0", got)
		}
		if got := rc.TPOT(); got != 0 {
			t.Fatalf("inverted TPOT=%v, want 0", got)
		}
		if got := rc.E2E(); got != 0 {
			t.Fatalf("inverted E2E=%v, want 0", got)
		}

		// Also check queued -> finished without dispatch when finishedAt < queuedAt.
		rc.dispatchedAt = time.Time{}
		if got := rc.QueueWait(); got != 0 {
			t.Fatalf("inverted queued->finished QueueWait=%v, want 0", got)
		}
	})
}
