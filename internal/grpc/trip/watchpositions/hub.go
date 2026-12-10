package watchpositions

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

const bufferSize = 16

var errSlowSubscriber = errors.New("переполнен буфер подписчика")

type Hub struct {
	mu      sync.Mutex
	byTrip  map[uuid.UUID]map[*subscription]struct{}
	updates map[uuid.UUID]*tripUpdate
	closed  bool
}

type subscription struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	positions chan domaintrip.Position
	finished  chan struct{}
}

func New() *Hub {
	return &Hub{
		byTrip:  make(map[uuid.UUID]map[*subscription]struct{}),
		updates: make(map[uuid.UUID]*tripUpdate),
	}
}

func (h *Hub) subscribe(ctx context.Context, id uuid.UUID) *subscription {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	ctx, cancel := context.WithCancelCause(ctx)
	sub := &subscription{
		ctx: ctx, cancel: cancel, positions: make(chan domaintrip.Position, bufferSize), finished: make(chan struct{}),
	}
	if h.byTrip[id] == nil {
		h.byTrip[id] = make(map[*subscription]struct{})
	}
	h.byTrip[id][sub] = struct{}{}
	return sub
}

func (h *Hub) unsubscribe(id uuid.UUID, sub *subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	subs := h.byTrip[id]
	delete(subs, sub)
	if len(subs) == 0 {
		delete(h.byTrip, id)
	}
	sub.cancel(nil)
}

func (h *Hub) Publish(position domaintrip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	subs := h.byTrip[position.TripId]
	for sub := range subs {
		select {
		case <-sub.finished:
			continue
		default:
		}
		select {
		case sub.positions <- position:
		default:
			delete(subs, sub)
			sub.cancel(errSlowSubscriber)
		}
	}
	if len(subs) == 0 {
		delete(h.byTrip, position.TripId)
	}
}

func (h *Hub) Finish(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.byTrip[id] {
		select {
		case <-sub.finished:
		default:
			close(sub.positions)
			close(sub.finished)
		}
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, subs := range h.byTrip {
		for sub := range subs {
			sub.cancel(nil)
		}
	}
	clear(h.byTrip)
}
