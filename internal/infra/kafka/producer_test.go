package kafka

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/domain/event"
)

func TestBuildEventRecord(t *testing.T) {
	now := time.Now().UTC()

	e := event.TripCompletedEvent{
		EventID:    uuid.New(),
		EventType:  event.TripCompletedType,
		TripID:     uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1500,
		StartedAt:  now.Add(-time.Hour),
		FinishedAt: now,
		OccurredAt: now,
	}

	record, err := buildEventRecord(
		context.Background(),
		"trip.events.v1",
		e,
	)
	if err != nil {
		t.Fatal(err)
	}

	if record.Topic != "trip.events.v1" ||
		string(record.Key) != e.TripID.String() {
		t.Fatal("unexpected topic or key")
	}

	headers := make(map[string]string)

	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}

	if headers["event_type"] != "trip.completed" ||
		headers["event_id"] != e.EventID.String() ||
		headers["content-type"] != "application/json" {
		t.Fatalf("unexpected headers: %v", headers)
	}

	var got event.TripCompletedEvent

	if err := json.Unmarshal(record.Value, &got); err != nil {
		t.Fatal(err)
	}

	if got.EventID != e.EventID ||
		got.EventType != e.EventType ||
		got.TripID != e.TripID ||
		got.UserID != e.UserID ||
		got.DriverID != e.DriverID ||
		got.Price != e.Price ||
		!got.StartedAt.Equal(e.StartedAt) ||
		!got.FinishedAt.Equal(e.FinishedAt) ||
		!got.OccurredAt.Equal(e.OccurredAt) {
		t.Fatalf("unexpected event: %+v", got)
	}
}
