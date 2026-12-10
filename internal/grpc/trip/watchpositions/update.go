package watchpositions

import (
	"context"

	"github.com/google/uuid"
)

type tripUpdate struct {
	slot chan struct{}
	refs int
}

// AcquireUpdate задаёт порядок коммита и уведомления для одной поездки.
func (h *Hub) AcquireUpdate(ctx context.Context, id uuid.UUID) (release func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	update := h.updates[id]
	if update == nil {
		update = &tripUpdate{slot: make(chan struct{}, 1)}
		h.updates[id] = update
	}
	update.refs++
	h.mu.Unlock()

	select {
	case update.slot <- struct{}{}:
		return func() {
			<-update.slot
			h.releaseUpdate(id, update)
		}, nil
	case <-ctx.Done():
		h.releaseUpdate(id, update)
		return nil, ctx.Err()
	}
}

func (h *Hub) releaseUpdate(id uuid.UUID, update *tripUpdate) {
	h.mu.Lock()
	defer h.mu.Unlock()
	update.refs--
	if update.refs == 0 {
		delete(h.updates, id)
	}
}
