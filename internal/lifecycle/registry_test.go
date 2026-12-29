package lifecycle

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestActiveRequestRegistryLifecycleAndCancel(t *testing.T) {
	reg := NewRegistry()
	rc := NewRequestContext("req-1", nil)
	var canceled atomic.Bool

	if !reg.TryRegister(rc.ID, func() { canceled.Store(true) }, rc.State) {
		t.Fatal("first TryRegister should succeed")
	}
	if reg.TryRegister(rc.ID, func() {}, rc.State) {
		t.Fatal("duplicate TryRegister should fail")
	}
	if reg.ActiveCount() != 1 {
		t.Fatalf("expected ActiveCount=1, got %d", reg.ActiveCount())
	}

	rc.MarkQueued()
	prev, ok := reg.Cancel(rc.ID)
	if !ok || prev != StateQueued || !canceled.Load() {
		t.Fatalf("expected cancel from queued, got prev=%s ok=%v canceled=%v", prev, ok, canceled.Load())
	}

	rc.Finalize(StateCanceledInQueue)
	if prev2, ok2 := reg.Cancel(rc.ID); ok2 || prev2 != StateCanceledInQueue {
		t.Fatalf("expected terminal request cancel to return ok=false, got prev=%s ok=%v", prev2, ok2)
	}

	reg.Unregister(rc.ID)
	if reg.ActiveCount() != 0 {
		t.Fatalf("expected ActiveCount=0 after Unregister, got %d", reg.ActiveCount())
	}
	if _, ok3 := reg.Cancel("missing"); ok3 {
		t.Fatal("missing request cancel should return ok=false")
	}
}

func TestActiveRequestRegistryConcurrentRace(t *testing.T) {
	reg := NewRegistry()
	const (
		numIDs     = 16
		goroutines = 64
	)

	var (
		winsPerID [numIDs]atomic.Int64
		phase1    sync.WaitGroup
		phase2    sync.WaitGroup
	)
	start := make(chan struct{})
	release := make(chan struct{})

	for g := 0; g < goroutines; g++ {
		g := g
		phase1.Add(1)
		phase2.Add(1)
		go func() {
			defer phase2.Done()
			<-start
			id := fmt.Sprintf("req-%d", g%numIDs)
			rc := NewRequestContext(id, nil)
			var canceled atomic.Bool
			won := reg.TryRegister(id, func() { canceled.Store(true) }, rc.State)
			if won {
				winsPerID[g%numIDs].Add(1)
				rc.MarkQueued()
				rc.MarkRunning()
				if g%2 == 0 {
					rc.Finalize(StateCompleted)
				}
			}
			phase1.Done()

			<-release
			for i := 0; i < 20; i++ {
				target := fmt.Sprintf("req-%d", (g+i)%numIDs)
				prev, ok := reg.Cancel(target)
				if ok && prev.IsTerminal() {
					t.Errorf("Cancel returned ok=true for terminal state %s", prev)
				}
				if cnt := reg.ActiveCount(); cnt < 0 || cnt > numIDs {
					t.Errorf("ActiveCount=%d out of [0, %d]", cnt, numIDs)
				}
			}
			if won {
				reg.Unregister(id)
			}
		}()
	}

	close(start)
	phase1.Wait()

	for i := 0; i < numIDs; i++ {
		if got := winsPerID[i].Load(); got != 1 {
			t.Fatalf("id req-%d had %d TryRegister wins, want exactly 1", i, got)
		}
	}
	if cnt := reg.ActiveCount(); cnt != numIDs {
		t.Fatalf("ActiveCount=%d during hold, want %d", cnt, numIDs)
	}

	close(release)
	phase2.Wait()

	if cnt := reg.ActiveCount(); cnt != 0 {
		t.Fatalf("ActiveCount=%d after all goroutines unregistered, want 0", cnt)
	}
}
