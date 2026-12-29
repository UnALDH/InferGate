package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueFullLoadShedding(t *testing.T) {
	s := New(1, 1, NewFIFOQueue())
	rel1, queued, err := s.Acquire(context.Background(), "r1", time.Second)
	if err != nil || queued {
		t.Fatalf("r1 should pass fast path: queued=%v err=%v", queued, err)
	}
	defer rel1()

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		rel2, _, e := s.Acquire(ctx2, "r2", time.Second)
		if rel2 != nil {
			defer rel2()
		}
		done2 <- e
	}()

	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 1 })

	start := time.Now()
	if _, _, err := s.Acquire(context.Background(), "r3", time.Second); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatalf("load shedding should be fast, took %v", time.Since(start))
	}

	cancel2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected r2 canceled, got %v", err)
	}
	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 0 })
}

func TestMidQueueCancelFreesCapacityImmediately(t *testing.T) {
	s := New(1, 2, NewFIFOQueue())
	rel1, _, err := s.Acquire(context.Background(), "r1", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan error, 1)
	go func() {
		rel, _, e := s.Acquire(ctx2, "r2", time.Second)
		if rel != nil {
			rel()
		}
		done2 <- e
	}()

	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	done3 := make(chan error, 1)
	go func() {
		rel, _, e := s.Acquire(ctx3, "r3", time.Second)
		if rel != nil {
			rel()
		}
		done3 <- e
	}()

	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 2 })

	// Cancel r2 while queued; queue len must drop from 2 -> 1 so r4 can enter.
	cancel2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected r2 canceled, got %v", err)
	}
	if st := s.Stats(); st.Queued != 1 {
		t.Fatalf("expected queued=1 after removing dead r2, got %+v", st)
	}

	done4 := make(chan error, 1)
	go func() {
		rel, _, e := s.Acquire(context.Background(), "r4", time.Second)
		if rel != nil {
			rel()
		}
		done4 <- e
	}()
	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 2 })

	rel1()
	// Double release must be safe and not drive inFlight negative.
	rel1()

	if err := <-done3; err != nil {
		t.Fatalf("r3 failed: %v", err)
	}
	if err := <-done4; err != nil {
		t.Fatalf("r4 failed: %v", err)
	}
	if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
		t.Fatalf("slot leak detected: %+v", st)
	}
}

func TestChaosCancelTimeoutHandoffNoSlotOrGoroutineLeak(t *testing.T) {
	queues := []struct {
		name string
		make func() WaitQueue
	}{
		{name: "fifo", make: func() WaitQueue { return NewFIFOQueue() }},
		{name: "virtual_deadline", make: func() WaitQueue { return NewVirtualDeadlineQueue() }},
	}

	for _, q := range queues {
		t.Run(q.name, func(t *testing.T) {
			baseGoroutines := runtime.NumGoroutine()
			s := New(3, 12, q.make())
			var peakInFlight atomic.Int64
			var enqueueCount atomic.Int64

			var wg sync.WaitGroup
			for i := 0; i < 200; i++ {
				wg.Add(1)
				id := i
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(id + 1)))
					timeout := time.Duration(rng.Intn(8)+1) * time.Millisecond
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()

					if rng.Intn(3) == 0 {
						cancelDelay := time.Duration(rng.Intn(5)) * time.Millisecond
						go func() {
							time.Sleep(cancelDelay)
							cancel()
						}()
					}

					vdl := time.Now().UnixMilli() + int64(rng.Intn(4000)) - 500
					rel, _, err := s.AcquireWithDeadline(ctx, fmt.Sprintf("r-%d", id), vdl, timeout,
						WithOnEnqueue(func(time.Time) {
							enqueueCount.Add(1)
						}),
					)
					if err != nil {
						return
					}
					cur := int64(s.Stats().InFlight)
					for {
						prev := peakInFlight.Load()
						if cur <= prev || peakInFlight.CompareAndSwap(prev, cur) {
							break
						}
					}
					time.Sleep(time.Duration(rng.Intn(4)+1) * time.Millisecond)
					rel()
					rel()
				}()
			}
			wg.Wait()

			if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
				t.Fatalf("expected clean scheduler state, got %+v", st)
			}
			if peakInFlight.Load() > 3 {
				t.Fatalf("maxConcurrency violated: peak=%d", peakInFlight.Load())
			}

			waitFor(t, 500*time.Millisecond, func() bool {
				return runtime.NumGoroutine() <= baseGoroutines+2
			})
		})
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

// Regression test for Task 1: on-enqueue hook must fire live while blocked in queue
// (and never fire on fast-path or queue_full rejections).
func TestWithOnEnqueueFiresLiveWhileQueued(t *testing.T) {
	s := New(1, 1, NewFIFOQueue())

	var fastCalled atomic.Bool
	rel1, queued1, err := s.Acquire(context.Background(), "r1", time.Second, WithOnEnqueue(func(time.Time) {
		fastCalled.Store(true)
	}))
	if err != nil || queued1 || fastCalled.Load() {
		t.Fatalf("fast-path should not invoke onEnqueue: queued=%v err=%v called=%v", queued1, err, fastCalled.Load())
	}
	defer rel1()

	var queuedCalled atomic.Bool
	var enqTime atomic.Int64
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		rel2, wasQueued, e := s.Acquire(ctx2, "r2", time.Second, WithOnEnqueue(func(at time.Time) {
			enqTime.Store(at.UnixNano())
			queuedCalled.Store(true)
		}))
		if rel2 != nil {
			rel2()
		}
		if !wasQueued {
			t.Errorf("expected r2 to report wasQueued=true")
		}
		done2 <- e
	}()

	// The instant Stats().Queued == 1, queuedCalled MUST already be true (lock-ordered guarantee).
	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 1 })
	if !queuedCalled.Load() || enqTime.Load() == 0 {
		t.Fatal("onEnqueue must have fired before Stats().Queued became visible")
	}

	// Queue-full rejection must NOT invoke onEnqueue.
	var fullCalled atomic.Bool
	if _, _, err := s.Acquire(context.Background(), "r3", time.Second, WithOnEnqueue(func(time.Time) {
		fullCalled.Store(true)
	})); !errors.Is(err, ErrQueueFull) || fullCalled.Load() {
		t.Fatalf("queue_full should not invoke onEnqueue: err=%v called=%v", err, fullCalled.Load())
	}

	cancel2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected r2 canceled, got %v", err)
	}
}

// Regression test for Task 6: Scheduler.Close fail-fasts queued requests with ErrShuttingDown
// while leaving in-flight slots intact until released.
func TestCloseFailFastsQueuedWithoutCorruptingInFlight(t *testing.T) {
	s := New(1, 4, NewFIFOQueue())
	rel1, _, err := s.Acquire(context.Background(), "r1", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	done2 := make(chan error, 1)
	go func() {
		rel, _, e := s.Acquire(context.Background(), "r2", 5*time.Second)
		if rel != nil {
			rel()
		}
		done2 <- e
	}()
	waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 1 })

	drained := s.Close()
	if drained != 1 {
		t.Fatalf("expected 1 drained waiter, got %d", drained)
	}
	select {
	case err := <-done2:
		if !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("expected ErrShuttingDown, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("queued waiter did not fail-fast on Close()")
	}

	// New arrivals after Close must fail-fast too.
	if _, _, err := s.Acquire(context.Background(), "r3", time.Second); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("expected ErrShuttingDown after Close, got %v", err)
	}

	// Running slot must still be 1 until released, then drop cleanly to 0.
	if st := s.Stats(); st.InFlight != 1 || st.Queued != 0 {
		t.Fatalf("unexpected stats before release: %+v", st)
	}
	// Double Close must be idempotent and return 0 without panicking.
	if drained2 := s.Close(); drained2 != 0 {
		t.Fatalf("expected second Close() to drain 0, got %d", drained2)
	}
	rel1()
	if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
		t.Fatalf("unexpected stats after release: %+v", st)
	}
}

// Regression test for P2 #1: if releaseLocked hands a slot off to a queued waiter and Close()
// wins s.mu before that waiter wakes on <-item.readyCh, the waiter must release the handed-off
// slot and return ErrShuttingDown rather than dispatching a brand-new request after shutdown.
func TestClosePostHandoffRaceReturnsErrShuttingDownWithoutLeak(t *testing.T) {
	t.Run("deterministic_post_handoff_close", func(t *testing.T) {
		s := New(1, 2, NewVirtualDeadlineQueue())
		_, _, err := s.Acquire(context.Background(), "r1", time.Second)
		if err != nil {
			t.Fatal(err)
		}

		type res struct {
			rel    func()
			queued bool
			err    error
		}
		done2 := make(chan res, 1)
		go func() {
			rel, q, e := s.AcquireWithDeadline(context.Background(), "r2", 100, 5*time.Second)
			done2 <- res{rel: rel, queued: q, err: e}
		}()
		waitFor(t, 200*time.Millisecond, func() bool { return s.Stats().Queued == 1 })

		// Hold s.mu across handoff + closed transition so r2 is guaranteed to wake on readyCh
		// and then observe item.abortedErr == nil && s.closed == true under s.mu.
		s.mu.Lock()
		s.releaseLocked() // pops r2, marks dispatched=true, closes r2.readyCh (inFlight stays 1)
		s.closed = true   // simulates Close() winning s.mu before r2 re-acquires it
		s.mu.Unlock()

		// Idempotent Close after closed=true must return 0.
		if drained := s.Close(); drained != 0 {
			t.Fatalf("expected 0 drained after handoff, got %d", drained)
		}

		select {
		case got := <-done2:
			if got.rel != nil || !got.queued || !errors.Is(got.err, ErrShuttingDown) {
				t.Fatalf("expected (nil, true, ErrShuttingDown), got (relNonNil=%v, queued=%v, err=%v)", got.rel != nil, got.queued, got.err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("r2 did not return after post-handoff Close")
		}

		if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
			t.Fatalf("slot leak after post-handoff Close: %+v", st)
		}
	})

	t.Run("concurrent_close_chaos_fifo_and_vdeadline", func(t *testing.T) {
		queues := []struct {
			name string
			make func() WaitQueue
		}{
			{name: "fifo", make: func() WaitQueue { return NewFIFOQueue() }},
			{name: "virtual_deadline", make: func() WaitQueue { return NewVirtualDeadlineQueue() }},
		}

		for _, q := range queues {
			t.Run(q.name, func(t *testing.T) {
				baseGoroutines := runtime.NumGoroutine()
				for round := 0; round < 30; round++ {
					s := New(2, 16, q.make())
					var peakInFlight atomic.Int64
					var stateChanges atomic.Int64
					s.SetOnStateChange(func() {
						stateChanges.Add(1)
					})

					var wg sync.WaitGroup
					for i := 0; i < 48; i++ {
						wg.Add(1)
						id := i
						go func() {
							defer wg.Done()
							rng := rand.New(rand.NewSource(int64(round*100 + id + 1)))
							ctx, cancel := context.WithCancel(context.Background())
							defer cancel()
							if rng.Intn(4) == 0 {
								cancelDelay := time.Duration(rng.Intn(3)) * time.Millisecond
								go func() {
									time.Sleep(cancelDelay)
									cancel()
								}()
							}
							vdl := time.Now().UnixMilli() + int64(rng.Intn(3000))
							timeout := time.Duration(rng.Intn(5)+1) * time.Millisecond
							rel, _, err := s.AcquireWithDeadline(ctx, fmt.Sprintf("r-%d-%d", round, id), vdl, timeout,
								WithOnEnqueue(func(time.Time) {}),
							)
							if err != nil {
								return
							}
							cur := int64(s.Stats().InFlight)
							for {
								prev := peakInFlight.Load()
								if cur <= prev || peakInFlight.CompareAndSwap(prev, cur) {
									break
								}
							}
							time.Sleep(time.Duration(rng.Intn(2)) * time.Millisecond)
							rel()
							rel()
						}()
					}

					// Race two concurrent Close() calls against active Acquire/release/cancel/timeout.
					wg.Add(2)
					go func() {
						defer wg.Done()
						time.Sleep(time.Duration(round%3) * time.Millisecond)
						_ = s.Close()
					}()
					go func() {
						defer wg.Done()
						time.Sleep(time.Duration((round+1)%3) * time.Millisecond)
						_ = s.Close()
					}()

					wg.Wait()
					if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
						t.Fatalf("round %d slot/queue leak after concurrent Close: %+v", round, st)
					}
					if peakInFlight.Load() > 2 {
						t.Fatalf("round %d maxConcurrency violated: peak=%d", round, peakInFlight.Load())
					}
					// Further Close and Acquire after shutdown must be safe.
					if drained := s.Close(); drained != 0 {
						t.Fatalf("round %d third Close drained=%d, want 0", round, drained)
					}
					if _, _, err := s.Acquire(context.Background(), "after-close", time.Second); !errors.Is(err, ErrShuttingDown) {
						t.Fatalf("round %d Acquire after Close=%v, want ErrShuttingDown", round, err)
					}
				}
				waitFor(t, 500*time.Millisecond, func() bool {
					return runtime.NumGoroutine() <= baseGoroutines+2
				})
			})
		}
	})
}

// recordingWaitQueue wraps a WaitQueue to capture the exact peak queue length on
// every Push while Scheduler.mu is held, without missing transient spikes.
type recordingWaitQueue struct {
	inner      WaitQueue
	peakQueued atomic.Int64
}

var _ WaitQueue = (*recordingWaitQueue)(nil)

func newRecordingWaitQueue(inner WaitQueue) *recordingWaitQueue {
	return &recordingWaitQueue{inner: inner}
}

func (q *recordingWaitQueue) Len() int {
	return q.inner.Len()
}

func (q *recordingWaitQueue) Push(item *QueueItem) {
	q.inner.Push(item)
	updateAtomicPeak(&q.peakQueued, int64(q.inner.Len()))
}

func (q *recordingWaitQueue) Pop() *QueueItem {
	return q.inner.Pop()
}

func (q *recordingWaitQueue) Remove(item *QueueItem) bool {
	return q.inner.Remove(item)
}

func (q *recordingWaitQueue) PeakQueued() int64 {
	return q.peakQueued.Load()
}

func updateAtomicPeak(peak *atomic.Int64, cur int64) {
	for {
		prev := peak.Load()
		if cur <= prev || peak.CompareAndSwap(prev, cur) {
			break
		}
	}
}

func TestStep1SaturationCancelAndReuse(t *testing.T) {
	const (
		maxConcurrency = 2
		maxQueueSize   = 3
		queueTimeout   = 5 * time.Second
		hangTimeout    = 2 * time.Second
	)

	cases := []struct {
		name             string
		makeQueue        func() WaitQueue
		wantLastQueuedID string
	}{
		{
			name:             "fifo",
			makeQueue:        func() WaitQueue { return NewFIFOQueue() },
			wantLastQueuedID: "q4",
		},
		{
			name:             "virtual_deadline",
			makeQueue:        func() WaitQueue { return NewVirtualDeadlineQueue() },
			wantLastQueuedID: "q3",
		},
	}

	type acquireResult struct {
		queued bool
		err    error
	}

	type slotWorker struct {
		reqID      string
		enqueuedCh chan struct{}
		acquiredCh chan struct{}
		releaseCh  chan struct{}
		doneCh     chan acquireResult
		cancel     context.CancelFunc
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rq := newRecordingWaitQueue(tc.makeQueue())
			s := New(maxConcurrency, maxQueueSize, rq)

			var curHolders atomic.Int64
			var peakHolders atomic.Int64
			var wg sync.WaitGroup

			testAbort := make(chan struct{})
			var workers []*slotWorker
			defer func() {
				close(testAbort)
				for _, w := range workers {
					w.cancel()
				}
				wg.Wait()
			}()

			waitCh := func(label string, ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(hangTimeout):
					t.Fatalf("timed out waiting for %s", label)
				}
			}

			waitResult := func(label string, ch <-chan acquireResult) acquireResult {
				t.Helper()
				select {
				case res := <-ch:
					return res
				case <-time.After(hangTimeout):
					t.Fatalf("timed out waiting for %s", label)
					return acquireResult{}
				}
			}

			waitWorker := func(label string, ch <-chan *slotWorker) *slotWorker {
				t.Helper()
				select {
				case w := <-ch:
					return w
				case <-time.After(hangTimeout):
					t.Fatalf("timed out waiting for %s", label)
					return nil
				}
			}

			launchWorker := func(reqID string, vdl int64, handedOffCh chan<- *slotWorker) *slotWorker {
				ctx, cancel := context.WithCancel(context.Background())
				w := &slotWorker{
					reqID:      reqID,
					enqueuedCh: make(chan struct{}, 1),
					acquiredCh: make(chan struct{}),
					releaseCh:  make(chan struct{}),
					doneCh:     make(chan acquireResult, 1),
					cancel:     cancel,
				}
				workers = append(workers, w)

				wg.Add(1)
				go func() {
					defer wg.Done()
					defer cancel()

					rel, queued, err := s.AcquireWithDeadline(ctx, reqID, vdl, queueTimeout,
						WithOnEnqueue(func(time.Time) {
							// Runs under Scheduler.mu: must stay non-blocking and never call back into Scheduler.
							select {
							case w.enqueuedCh <- struct{}{}:
							default:
							}
						}),
					)
					if err != nil {
						w.doneCh <- acquireResult{queued: queued, err: err}
						return
					}

					// Track active holders strictly inside [Acquire return, release() call).
					cur := curHolders.Add(1)
					updateAtomicPeak(&peakHolders, cur)
					close(w.acquiredCh)
					if handedOffCh != nil {
						select {
						case handedOffCh <- w:
						case <-testAbort:
						}
					}

					select {
					case <-w.releaseCh:
					case <-testAbort:
					}

					// Decrement right before release() so the release->handoff happens-before
					// the next waiter increments curHolders.
					curHolders.Add(-1)
					rel()
					rel() // double-release must stay idempotent

					w.doneCh <- acquireResult{queued: queued, err: nil}
				}()
				return w
			}

			baseDeadline := time.Now().UnixMilli()

			// 1. Acquire both running slots (C=2) and block both holders on releaseCh.
			r1 := launchWorker("r1", baseDeadline, nil)
			waitCh("r1 acquired", r1.acquiredCh)
			r2 := launchWorker("r2", baseDeadline, nil)
			waitCh("r2 acquired", r2.acquiredCh)

			if len(r1.enqueuedCh) != 0 || len(r2.enqueuedCh) != 0 {
				t.Fatalf("fast-path holders must not trigger onEnqueue")
			}
			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: 0}) {
				t.Fatalf("stats after running saturation: got %+v, want {InFlight:%d Queued:0}", st, maxConcurrency)
			}
			if got := curHolders.Load(); got != maxConcurrency {
				t.Fatalf("curHolders after running saturation: got %d, want %d", got, maxConcurrency)
			}

			// 2. Deterministically fill the wait queue (Q=3) via WithOnEnqueue channel signals.
			handedOffCh := make(chan *slotWorker, 4)
			q1 := launchWorker("q1", baseDeadline+1000, handedOffCh)
			waitCh("q1 enqueued", q1.enqueuedCh)
			q2 := launchWorker("q2", baseDeadline+2000, handedOffCh)
			waitCh("q2 enqueued", q2.enqueuedCh)
			q3 := launchWorker("q3", baseDeadline+3000, handedOffCh)
			waitCh("q3 enqueued", q3.enqueuedCh)

			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: maxQueueSize}) {
				t.Fatalf("stats at full saturation: got %+v, want {InFlight:%d Queued:%d}", st, maxConcurrency, maxQueueSize)
			}
			if got := rq.PeakQueued(); got != maxQueueSize {
				t.Fatalf("peakQueued at full saturation: got %d, want %d", got, maxQueueSize)
			}

			// 3. While fully saturated (2 running + 3 queued), overflow1 must fail with ErrQueueFull.
			var overflow1Enqueued atomic.Bool
			relOver1, queuedOver1, errOver1 := s.AcquireWithDeadline(
				context.Background(),
				"overflow1",
				baseDeadline+100,
				queueTimeout,
				WithOnEnqueue(func(time.Time) {
					overflow1Enqueued.Store(true)
				}),
			)
			if relOver1 != nil || queuedOver1 || !errors.Is(errOver1, ErrQueueFull) {
				t.Fatalf("overflow1: got (relNonNil=%v, queued=%v, err=%v), want (false, false, ErrQueueFull)", relOver1 != nil, queuedOver1, errOver1)
			}
			if overflow1Enqueued.Load() {
				t.Fatal("overflow1: onEnqueue must not fire on ErrQueueFull")
			}

			// 4. Cancel mid-queue request q2, confirm Queued drops to 2, enqueue replacement q4,
			// and confirm a second overflow still fails with ErrQueueFull.
			q2.cancel()
			resQ2 := waitResult("q2 canceled", q2.doneCh)
			if !resQ2.queued || !errors.Is(resQ2.err, context.Canceled) {
				t.Fatalf("q2: got %+v, want {queued:true err:context.Canceled}", resQ2)
			}
			select {
			case <-q2.acquiredCh:
				t.Fatal("canceled queued request q2 must never acquire a slot")
			default:
			}
			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: maxQueueSize - 1}) {
				t.Fatalf("stats after q2 cancel: got %+v, want {InFlight:%d Queued:%d}", st, maxConcurrency, maxQueueSize-1)
			}

			q4 := launchWorker("q4", baseDeadline+500, handedOffCh)
			waitCh("q4 enqueued", q4.enqueuedCh)
			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: maxQueueSize}) {
				t.Fatalf("stats after q4 replacement enqueue: got %+v, want {InFlight:%d Queued:%d}", st, maxConcurrency, maxQueueSize)
			}

			var overflow2Enqueued atomic.Bool
			relOver2, queuedOver2, errOver2 := s.AcquireWithDeadline(
				context.Background(),
				"overflow2",
				baseDeadline+50,
				queueTimeout,
				WithOnEnqueue(func(time.Time) {
					overflow2Enqueued.Store(true)
				}),
			)
			if relOver2 != nil || queuedOver2 || !errors.Is(errOver2, ErrQueueFull) {
				t.Fatalf("overflow2: got (relNonNil=%v, queued=%v, err=%v), want (false, false, ErrQueueFull)", relOver2 != nil, queuedOver2, errOver2)
			}
			if overflow2Enqueued.Load() {
				t.Fatal("overflow2: onEnqueue must not fire on ErrQueueFull")
			}

			// 5. Release r1 & r2 and deterministically drain q1, q3, q4 through handoffs.
			close(r1.releaseCh)
			close(r2.releaseCh)
			resR1 := waitResult("r1 done", r1.doneCh)
			resR2 := waitResult("r2 done", r2.doneCh)
			if resR1.queued || resR1.err != nil {
				t.Fatalf("r1: got %+v, want {queued:false err:nil}", resR1)
			}
			if resR2.queued || resR2.err != nil {
				t.Fatalf("r2: got %+v, want {queued:false err:nil}", resR2)
			}

			h1 := waitWorker("handed-off #1", handedOffCh)
			h2 := waitWorker("handed-off #2", handedOffCh)
			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: 1}) {
				t.Fatalf("stats after first two handoffs: got %+v, want {InFlight:%d Queued:1}", st, maxConcurrency)
			}
			if got := curHolders.Load(); got != maxConcurrency {
				t.Fatalf("curHolders after first two handoffs: got %d, want %d", got, maxConcurrency)
			}

			close(h1.releaseCh)
			resH1 := waitResult("h1 done", h1.doneCh)
			if !resH1.queued || resH1.err != nil {
				t.Fatalf("h1 (%s): got %+v, want {queued:true err:nil}", h1.reqID, resH1)
			}

			h3 := waitWorker("handed-off #3", handedOffCh)
			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: 0}) {
				t.Fatalf("stats after third handoff: got %+v, want {InFlight:%d Queued:0}", st, maxConcurrency)
			}
			if got := curHolders.Load(); got != maxConcurrency {
				t.Fatalf("curHolders after third handoff: got %d, want %d", got, maxConcurrency)
			}

			gotHandedOff := map[string]int{
				h1.reqID: 1,
			}
			gotHandedOff[h2.reqID]++
			gotHandedOff[h3.reqID]++
			for _, wantID := range []string{"q1", "q3", "q4"} {
				if gotHandedOff[wantID] != 1 {
					t.Fatalf("expected queued worker %s to acquire once, got %v", wantID, gotHandedOff)
				}
			}
			if len(gotHandedOff) != 3 {
				t.Fatalf("unexpected handed-off worker set: %v", gotHandedOff)
			}
			if h3.reqID != tc.wantLastQueuedID {
				t.Fatalf("last handed-off worker: got %s, want %s", h3.reqID, tc.wantLastQueuedID)
			}

			close(h2.releaseCh)
			close(h3.releaseCh)
			resH2 := waitResult("h2 done", h2.doneCh)
			resH3 := waitResult("h3 done", h3.doneCh)
			if !resH2.queued || resH2.err != nil {
				t.Fatalf("h2 (%s): got %+v, want {queued:true err:nil}", h2.reqID, resH2)
			}
			if !resH3.queued || resH3.err != nil {
				t.Fatalf("h3 (%s): got %+v, want {queued:true err:nil}", h3.reqID, resH3)
			}

			wg.Wait()

			// Hard assertions on observed peaks and post-drain zero occupancy.
			if got := peakHolders.Load(); got != maxConcurrency {
				t.Fatalf("peakHolders: got %d, want exact %d", got, maxConcurrency)
			}
			if got := rq.PeakQueued(); got != maxQueueSize {
				t.Fatalf("recordingWaitQueue.peakQueued: got %d, want exact %d", got, maxQueueSize)
			}
			if got := curHolders.Load(); got != 0 {
				t.Fatalf("curHolders after drain: got %d, want 0", got)
			}
			if st := s.Stats(); st != (Snapshot{InFlight: 0, Queued: 0}) {
				t.Fatalf("stats after drain: got %+v, want {InFlight:0 Queued:0}", st)
			}

			// 6. Reusability proof: immediately acquire C=2 fresh slots concurrently,
			// confirm InFlight==2, release both, and confirm Stats returns to {0, 0}.
			reuse1 := launchWorker("reuse1", baseDeadline+4000, nil)
			reuse2 := launchWorker("reuse2", baseDeadline+4001, nil)
			waitCh("reuse1 acquired", reuse1.acquiredCh)
			waitCh("reuse2 acquired", reuse2.acquiredCh)

			if st := s.Stats(); st != (Snapshot{InFlight: maxConcurrency, Queued: 0}) {
				t.Fatalf("stats during reuse: got %+v, want {InFlight:%d Queued:0}", st, maxConcurrency)
			}
			if got := curHolders.Load(); got != maxConcurrency {
				t.Fatalf("curHolders during reuse: got %d, want %d", got, maxConcurrency)
			}

			close(reuse1.releaseCh)
			close(reuse2.releaseCh)
			resReuse1 := waitResult("reuse1 done", reuse1.doneCh)
			resReuse2 := waitResult("reuse2 done", reuse2.doneCh)
			if resReuse1.queued || resReuse1.err != nil {
				t.Fatalf("reuse1: got %+v, want {queued:false err:nil}", resReuse1)
			}
			if resReuse2.queued || resReuse2.err != nil {
				t.Fatalf("reuse2: got %+v, want {queued:false err:nil}", resReuse2)
			}

			wg.Wait()

			if st := s.Stats(); st != (Snapshot{InFlight: 0, Queued: 0}) {
				t.Fatalf("final stats after reuse: got %+v, want {InFlight:0 Queued:0}", st)
			}
			if got := curHolders.Load(); got != 0 {
				t.Fatalf("final curHolders after reuse: got %d, want 0", got)
			}
			if got := peakHolders.Load(); got != maxConcurrency {
				t.Fatalf("final peakHolders after reuse: got %d, want exact %d", got, maxConcurrency)
			}
			if got := rq.PeakQueued(); got != maxQueueSize {
				t.Fatalf("final recordingWaitQueue.peakQueued after reuse: got %d, want exact %d", got, maxQueueSize)
			}
		})
	}
}
