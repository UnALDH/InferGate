package lifecycle

import (
	"sync"
)

type ActiveEntry struct {
	Cancel func()
	State  func() State
}

// ActiveRequestRegistry tracks live queued/running requests for explicit DELETE cancellation.
type ActiveRequestRegistry struct {
	mu      sync.RWMutex
	entries map[string]ActiveEntry
}

func NewRegistry() *ActiveRequestRegistry {
	return &ActiveRequestRegistry{
		entries: make(map[string]ActiveEntry),
	}
}

// TryRegister inserts id only if no live request currently holds it.
func (r *ActiveRequestRegistry) TryRegister(id string, cancel func(), stateFn func() State) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.entries[id]; exists {
		return false
	}
	r.entries[id] = ActiveEntry{Cancel: cancel, State: stateFn}
	return true
}

func (r *ActiveRequestRegistry) Unregister(id string) {
	r.mu.Lock()
	delete(r.entries, id)
	r.mu.Unlock()
}

func (r *ActiveRequestRegistry) Cancel(id string) (State, bool) {
	r.mu.RLock()
	entry, ok := r.entries[id]
	r.mu.RUnlock()
	if !ok {
		return StateArrived, false
	}
	prev := StateArrived
	if entry.State != nil {
		prev = entry.State()
	}
	if prev.IsTerminal() {
		return prev, false
	}
	if entry.Cancel != nil {
		entry.Cancel()
	}
	return prev, true
}

func (r *ActiveRequestRegistry) ActiveCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.entries)
}
