package positions

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/model"
)

var (
	ErrHubClosed      = errors.New("position hub is closed")
	ErrSlowSubscriber = errors.New("subscriber buffer overflow")
)

type Subscription struct {
	Positions chan model.Position
	Done      chan struct{}
	err       error
}

func (s *Subscription) Err() error {
	<-s.Done
	return s.err
}

type Hub struct {
	mu          sync.Mutex
	subscribers map[uuid.UUID]map[*Subscription]struct{}
	bufferSize  int
	closed      bool
}

func New(bufferSize int) *Hub {
	if bufferSize < 1 {
		bufferSize = 1
	}

	return &Hub{
		subscribers: make(map[uuid.UUID]map[*Subscription]struct{}),
		bufferSize:  bufferSize,
	}
}

func (h *Hub) Subscribe(
	tripID uuid.UUID,
) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, ErrHubClosed
	}

	sub := &Subscription{
		Positions: make(chan model.Position, h.bufferSize),
		Done:      make(chan struct{}),
	}

	if h.subscribers[tripID] == nil {
		h.subscribers[tripID] = make(map[*Subscription]struct{})
	}

	h.subscribers[tripID][sub] = struct{}{}

	return sub, nil
}

func (h *Hub) Unsubscribe(
	tripID uuid.UUID,
	sub *Subscription,
) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.remove(tripID, sub, nil)
}

func (h *Hub) Publish(p model.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for sub := range h.subscribers[p.TripID] {
		select {
		case sub.Positions <- p:
		default:
			h.remove(p.TripID, sub, ErrSlowSubscriber)
		}
	}
}

func (h *Hub) Finish(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for sub := range h.subscribers[tripID] {
		h.remove(tripID, sub, nil)
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.closed = true

	for tripID, subscribers := range h.subscribers {
		for sub := range subscribers {
			h.remove(tripID, sub, nil)
		}
	}
}

func (h *Hub) remove(
	tripID uuid.UUID,
	sub *Subscription,
	err error,
) {
	subscribers := h.subscribers[tripID]

	if _, ok := subscribers[sub]; !ok {
		return
	}

	delete(subscribers, sub)

	sub.err = err
	close(sub.Done)
	close(sub.Positions)

	if len(subscribers) == 0 {
		delete(h.subscribers, tripID)
	}
}
