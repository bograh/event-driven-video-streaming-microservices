package jobs

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// registry maps a video to the cancel function of its job running in this process (spec §5.5).
type registry struct {
	mu      sync.Mutex
	cancels map[uuid.UUID]context.CancelCauseFunc
}

func newRegistry() *registry { return &registry{cancels: map[uuid.UUID]context.CancelCauseFunc{}} }

func (r *registry) register(id uuid.UUID, cancel context.CancelCauseFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cancels[id] = cancel
}

func (r *registry) unregister(id uuid.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.cancels, id)
}

// cancel stops the video's running job with cause ErrDeleted and reports whether one was running.
func (r *registry) cancel(id uuid.UUID) bool {
	r.mu.Lock()
	cancel, ok := r.cancels[id]
	r.mu.Unlock()
	if ok {
		cancel(ErrDeleted)
	}
	return ok
}
