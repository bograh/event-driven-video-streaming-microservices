package jobs

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// registration is one job's entry; its identity lets a finished job remove only its own entry.
type registration struct{ cancel context.CancelCauseFunc }

// registry maps a video to the cancel function of its job running in this process (spec §5.5).
type registry struct {
	mu      sync.Mutex
	entries map[uuid.UUID]*registration
}

func newRegistry() *registry { return &registry{entries: map[uuid.UUID]*registration{}} }

func (r *registry) register(id uuid.UUID, cancel context.CancelCauseFunc) *registration {
	reg := &registration{cancel: cancel}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[id] = reg
	return reg
}

// unregister removes the entry only if it is still reg, so an overlapping newer job keeps its own.
func (r *registry) unregister(id uuid.UUID, reg *registration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries[id] == reg {
		delete(r.entries, id)
	}
}

// cancel stops the video's running job with cause ErrDeleted and reports whether one was running.
func (r *registry) cancel(id uuid.UUID) bool {
	r.mu.Lock()
	reg, ok := r.entries[id]
	r.mu.Unlock()
	if ok {
		reg.cancel(ErrDeleted)
	}
	return ok
}
