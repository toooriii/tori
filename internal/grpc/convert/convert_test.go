package convert

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/toooriii/tori/internal/domain/trip"
	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/model"
)

func TestTimestamp(t *testing.T) {
	now := time.Date(
		2026, 12, 7, 12, 0, 0, 0, time.UTC,
	)

	got := Timestamp(now)

	if got == nil {
		t.Fatal("timestamp is nil")
	}

	if !got.AsTime().Equal(now) {
		t.Fatalf("unexpected timestamp: %v", got)
	}
}

func TestTimestamp_Zero(t *testing.T) {
	if got := Timestamp(time.Time{}); got != nil {
		t.Fatalf("expected nil, got %v", got)
	}
}

func TestOptionalTimestamp_Nil(t *testing.T) {
	if got := OptionalTimestamp(nil); got != nil {
		t.Fatalf("expected nil, got %v", got)
	}
}

func TestOptionalTimestamp_Value(t *testing.T) {
	now := time.Date(
		2026, 12, 7, 12, 0, 0, 0, time.UTC,
	)

	got := OptionalTimestamp(&now)

	if got == nil || !got.AsTime().Equal(now) {
		t.Fatalf("unexpected timestamp: %v", got)
	}
}

func TestUUID(t *testing.T) {
	id := uuid.New()

	got, err := UUID(id.String(), "trip_id")
	if err != nil || got != id {
		t.Fatalf("id=%v err=%v", got, err)
	}

	for _, value := range []string{"", "invalid", uuid.Nil.String()} {
		_, err := UUID(value, "trip_id")

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestPoint(t *testing.T) {
	got, err := Point(&tripv1.Coordinates{
		Latitude:  59.9,
		Longitude: 30.3,
	})

	if err != nil || got.Latitude != 59.9 ||
		got.Longitude != 30.3 {
		t.Fatalf("point=%+v err=%v", got, err)
	}

	for _, p := range []*tripv1.Coordinates{
		nil,
		{Latitude: math.NaN()},
		{Longitude: math.Inf(1)},
	} {
		_, err := Point(p)

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestTime(t *testing.T) {
	now := time.Now().UTC()

	got, err := Time(timestamppb.New(now))

	if err != nil || !got.Equal(now) {
		t.Fatalf("time=%v err=%v", got, err)
	}

	for _, value := range []*timestamppb.Timestamp{
		nil,
		{Nanos: -1},
	} {
		_, err := Time(value)

		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestTrip(t *testing.T) {
	id := uuid.New()
	now := time.Now().UTC()

	mt := model.Trip{
		ID:        id,
		Price:     1500,
		Status:    trip.StatusActive,
		StartedAt: now,
		Start: model.Point{
			Latitude:  59.9,
			Longitude: 30.3,
		},
	}

	got := Trip(mt)

	if got.GetId() != id.String() ||
		got.GetPrice() != 1500 ||
		got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE ||
		got.GetStartPoint().GetLatitude() != 59.9 ||
		!got.GetStartedAt().AsTime().Equal(now) ||
		got.GetFinishedAt() != nil {
		t.Fatalf("unexpected trip: %v", got)
	}

	mt.Status = trip.StatusCompleted
	mt.FinishedAt = &now

	got = Trip(mt)

	if got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED ||
		!got.GetFinishedAt().AsTime().Equal(now) {
		t.Fatalf("unexpected completed trip: %v", got)
	}
}

func TestPosition(t *testing.T) {
	id := uuid.New()
	now := time.Now().UTC()

	p := model.Position{
		ID:         42,
		TripID:     id,
		RecordedAt: now,
	}

	got := Position(p)

	if got.GetId() != 42 ||
		got.GetTripId() != id.String() ||
		!got.GetRecordedAt().AsTime().Equal(now) {
		t.Fatalf("unexpected position: %v", got)
	}
}
