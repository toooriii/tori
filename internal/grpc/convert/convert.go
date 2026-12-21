package convert

import (
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/toooriii/tori/internal/domain/trip"
	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/model"
)

func UUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, status.Errorf(
			codes.InvalidArgument, "%s must be a valid UUID", field,
		)
	}

	return id, nil
}

func Point(p *tripv1.Coordinates) (model.Point, error) {
	if p == nil {
		return model.Point{}, status.Error(
			codes.InvalidArgument, "coordinates are required",
		)
	}

	if math.IsNaN(p.Latitude) || math.IsNaN(p.Longitude) ||
		math.IsInf(p.Latitude, 0) || math.IsInf(p.Longitude, 0) {
		return model.Point{}, status.Error(
			codes.InvalidArgument, "coordinates must be finite",
		)
	}

	return model.Point{
		Latitude:  p.Latitude,
		Longitude: p.Longitude,
	}, nil
}

func Time(t *timestamppb.Timestamp) (time.Time, error) {
	if t == nil {
		return time.Time{}, status.Error(
			codes.InvalidArgument, "timestamp is required",
		)
	}

	if err := t.CheckValid(); err != nil {
		return time.Time{}, status.Error(
			codes.InvalidArgument, "invalid timestamp",
		)
	}

	return t.AsTime().UTC(), nil
}

func Timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}

	return timestamppb.New(t.UTC())
}

func OptionalTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}

	return Timestamp(*t)
}

func Trip(t model.Trip) *tripv1.Trip {
	s := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED

	switch t.Status {
	case trip.StatusActive:
		s = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		s = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}

	return &tripv1.Trip{
		Id:       t.ID.String(),
		UserId:   t.UserID.String(),
		DriverId: t.DriverID.String(),
		StartPoint: &tripv1.Coordinates{
			Latitude:  t.Start.Latitude,
			Longitude: t.Start.Longitude,
		},
		EndPoint: &tripv1.Coordinates{
			Latitude:  t.End.Latitude,
			Longitude: t.End.Longitude,
		},
		Price:          t.Price,
		Status:         s,
		StartedAt:      Timestamp(t.StartedAt),
		FinishedAt:     OptionalTimestamp(t.FinishedAt),
		LastPositionAt: OptionalTimestamp(t.LastPositionAt),
	}
}

func Position(p model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:     p.ID,
		TripId: p.TripID.String(),
		Coordinates: &tripv1.Coordinates{
			Latitude:  p.Coordinates.Latitude,
			Longitude: p.Coordinates.Longitude,
		},
		RecordedAt: Timestamp(p.RecordedAt),
	}
}
