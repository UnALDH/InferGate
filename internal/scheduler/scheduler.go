package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrQueueFull    = errors.New("inference queue is full")
	ErrQueueTimeout = errors.New("queue wait timeout exceeded")
	ErrShuttingDown = errors.New("scheduler is shutting down")
)

type acquireOptions struct {
	onEnqueue func(time.Time)
}

// AcquireOption configures optional behavior of AcquireWithDeadline.
type AcquireOption func(*acquireOptions)

// WithOnEnqueue registers a callback invoked while holding the scheduler lock right after
// the request is pushed into the bounded wait queue. Because it executes before the lock
// is released, any external observer seeing Queued > 0 is guaranteed to observe the
// post-enqueue state. The callback must be non-blocking and must not call back into Scheduler.
func WithOnEnqueue(fn func(enqueuedAt time.Time)) AcquireOption {
	return func(o *acquireOptions) {
		o.onEnqueue = fn
	}
}

type Scheduler struct {
	mu             sync.Mutex
	maxConcurrency int
	maxQueueSize   int
	inFlight       int
	closed         bool
	queue          WaitQueue
	onStateChange  func()
}

// SetOnStateChange registers an optional callback invoked after enqueue/drain state changes.
func (s *Scheduler) SetOnStateChange(fn func()) {
	s.mu.Lock()
	s.onStateChange = fn
	s.mu.Unlock()
}

func New(maxConcurrency, maxQueueSize int, queue WaitQueue) *Scheduler {
	if maxConcurrency < 1 {
		maxConcurrency = 1
	}
	if maxQueueSize < 0 {
		maxQueueSize = 0
	}
	if queue == nil {
		queue = NewFIFOQueue()
	}
	return &Scheduler{
		maxConcurrency: maxConcurrency,
		maxQueueSize:   maxQueueSize,
		queue:          queue,
	}
}

type Snapshot struct {
	InFlight int
	Queued   int
}

func (s *Scheduler) MaxConcurrency() int { return s.maxConcurrency }
func (s *Scheduler) MaxQueueSize() int   { return s.maxQueueSize }

func (s *Scheduler) Stats() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Snapshot{
		InFlight: s.inFlight,
		Queued:   s.queue.Len(),
	}
}

// Close marks the scheduler as shutting down and fail-fasts all currently queued requests
// with ErrShuttingDown while leaving already-running in-flight slots undisturbed.
func (s *Scheduler) Close() int {
	s.mu.Lock()
	s.closed = true
	drained := 0
	for s.queue.Len() > 0 {
		item := s.queue.Pop()
		item.abortedErr = ErrShuttingDown
		close(item.readyCh)
		drained++
	}
	onChange := s.onStateChange
	s.mu.Unlock()
	if onChange != nil {
		onChange()
	}
	return drained
}

// Acquire returns (release, queued, err) using current timestamp as deadline key.
func (s *Scheduler) Acquire(ctx context.Context, reqID string, queueTimeout time.Duration, opts ...AcquireOption) (func(), bool, error) {
	return s.AcquireWithDeadline(ctx, reqID, time.Now().UnixMilli(), queueTimeout, opts...)
}

// AcquireWithDeadline supports Virtual-Deadline priority ordering while sharing the exact same
// race-safe handoff and cancellation invariants.
func (s *Scheduler) AcquireWithDeadline(ctx context.Context, reqID string, virtualDeadlineMs int64, queueTimeout time.Duration, opts ...AcquireOption) (func(), bool, error) {
	var cfg acquireOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, false, ErrShuttingDown
	}
	if s.inFlight < s.maxConcurrency && s.queue.Len() == 0 {
		s.inFlight++
		s.mu.Unlock()
		return s.makeRelease(), false, nil
	}

	if s.queue.Len() >= s.maxQueueSize {
		s.mu.Unlock()
		return nil, false, ErrQueueFull
	}

	item := &QueueItem{
		ReqID:             reqID,
		EnqueuedAt:        time.Now(),
		VirtualDeadlineMs: virtualDeadlineMs,
		readyCh:           make(chan struct{}),
		heapIndex:         -1,
	}
	s.queue.Push(item)
	if cfg.onEnqueue != nil {
		cfg.onEnqueue(item.EnqueuedAt)
	}
	onChange := s.onStateChange
	s.mu.Unlock()
	if onChange != nil {
		onChange()
	}

	var timeoutCh <-chan time.Time
	var timer *time.Timer
	if queueTimeout > 0 {
		timer = time.NewTimer(queueTimeout)
		timeoutCh = timer.C
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
	}

	select {
	case <-item.readyCh:
		s.mu.Lock()
		abortedErr := item.abortedErr
		if abortedErr == nil && s.closed {
			s.releaseLocked()
			s.mu.Unlock()
			return nil, true, ErrShuttingDown
		}
		s.mu.Unlock()
		if abortedErr != nil {
			return nil, true, abortedErr
		}
		if err := ctx.Err(); err != nil {
			s.releaseOne()
			return nil, true, err
		}
		return s.makeRelease(), true, nil

	case <-timeoutCh:
		s.abortQueued(item)
		return nil, true, ErrQueueTimeout

	case <-ctx.Done():
		s.abortQueued(item)
		return nil, true, ctx.Err()
	}
}

func (s *Scheduler) abortQueued(item *QueueItem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item.dispatched {
		s.releaseLocked()
		return
	}
	s.queue.Remove(item)
}

func (s *Scheduler) makeRelease() func() {
	var once sync.Once
	return func() {
		once.Do(s.releaseOne)
	}
}

func (s *Scheduler) releaseOne() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked()
}

func (s *Scheduler) releaseLocked() {
	if s.queue.Len() > 0 {
		next := s.queue.Pop()
		next.dispatched = true
		close(next.readyCh)
		return
	}
	s.inFlight--
}
