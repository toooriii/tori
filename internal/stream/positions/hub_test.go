package positions

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/model"
)

func TestHub_Publish(t *testing.T) {
	h := New(4)
	defer h.Close()

	tripID := uuid.New()

	first, err := h.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}

	second, err := h.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}

	p := model.Position{
		ID:     1,
		TripID: tripID,
	}

	h.Publish(p)

	for _, sub := range []*Subscription{first, second} {
		select {
		case got := <-sub.Positions:
			if got.ID != p.ID {
				t.Fatalf("unexpected position: %+v", got)
			}
		default:
			t.Fatal("position was not delivered")
		}
	}
}

func TestHub_Finish(t *testing.T) {
	h := New(4)
	defer h.Close()

	tripID := uuid.New()

	sub, err := h.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}

	h.Finish(tripID)

	select {
	case <-sub.Done:
	default:
		t.Fatal("subscription is not closed")
	}
}

func TestHub_SlowSubscriber(t *testing.T) {
	h := New(1)
	defer h.Close()

	tripID := uuid.New()

	slow, err := h.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}

	fast, err := h.Subscribe(tripID)
	if err != nil {
		t.Fatal(err)
	}

	h.Publish(model.Position{
		ID:     1,
		TripID: tripID,
	})

	select {
	case <-fast.Positions:
	default:
		t.Fatal("first position was not delivered")
	}

	h.Publish(model.Position{
		ID:     2,
		TripID: tripID,
	})

	select {
	case <-slow.Done:
		if !errors.Is(slow.Err(), ErrSlowSubscriber) {
			t.Fatal("unexpected subscription error")
		}
	default:
		t.Fatal("slow subscriber was not removed")
	}

	select {
	case got := <-fast.Positions:
		if got.ID != 2 {
			t.Fatal("unexpected position")
		}
	default:
		t.Fatal("fast subscriber was blocked")
	}
}

func TestHub_Close(t *testing.T) {
	h := New(4)

	sub, err := h.Subscribe(uuid.New())
	if err != nil {
		t.Fatal(err)
	}

	h.Close()

	select {
	case <-sub.Done:
	default:
		t.Fatal("subscription was not closed")
	}

	_, err = h.Subscribe(uuid.New())
	if !errors.Is(err, ErrHubClosed) {
		t.Fatalf("unexpected error: %v", err)
	}
}
