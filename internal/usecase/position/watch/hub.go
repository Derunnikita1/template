package watch

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

var ErrSlowSubscriber = errors.New("position subscriber buffer is full")

type Hub struct {
	mu          sync.Mutex
	subscribers map[uuid.UUID]map[*Subscription]struct{}
	capacity    int
	closed      bool
}

type Subscription struct {
	hub       *Hub
	id        uuid.UUID
	positions chan domaintrip.Position
	done      chan struct{}
	err       error
}

func NewHub(capacity int) *Hub {
	return &Hub{capacity: capacity, subscribers: make(map[uuid.UUID]map[*Subscription]struct{})}
}

func (h *Hub) subscribe(id uuid.UUID) *Subscription {
	s := &Subscription{hub: h, id: id, positions: make(chan domaintrip.Position, h.capacity), done: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		close(s.done)
		return s
	}
	if h.subscribers[id] == nil {
		h.subscribers[id] = make(map[*Subscription]struct{})
	}
	h.subscribers[id][s] = struct{}{}
	return s
}

func (h *Hub) PositionSaved(position domaintrip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[position.TripID] {
		select {
		case s.positions <- position:
		default:
			h.remove(s, ErrSlowSubscriber)
		}
	}
}

func (h *Hub) Finish(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subscribers[id] {
		h.remove(s, nil)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, subscriptions := range h.subscribers {
		for s := range subscriptions {
			h.remove(s, nil)
		}
	}
}

func (h *Hub) remove(s *Subscription, err error) {
	subscriptions := h.subscribers[s.id]
	if _, ok := subscriptions[s]; !ok {
		return
	}
	delete(subscriptions, s)
	if len(subscriptions) == 0 {
		delete(h.subscribers, s.id)
	}
	s.err = err
	close(s.done)
}

func (s *Subscription) Positions() <-chan domaintrip.Position { return s.positions }

func (s *Subscription) Done() <-chan struct{} { return s.done }

func (s *Subscription) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.remove(s, nil)
}
