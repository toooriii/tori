package grpc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/toooriii/tori/internal/domain/trip"
	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	grpcCreate "github.com/toooriii/tori/internal/grpc/trip/create"
	grpcFinish "github.com/toooriii/tori/internal/grpc/trip/finish"
	grpcGet "github.com/toooriii/tori/internal/grpc/trip/get"
	grpcAdd "github.com/toooriii/tori/internal/grpc/trip/position/add"
	grpcList "github.com/toooriii/tori/internal/grpc/trip/position/list"
	"github.com/toooriii/tori/internal/model"
	createUC "github.com/toooriii/tori/internal/usecase/trip/create"
	addUC "github.com/toooriii/tori/internal/usecase/trip/position/add"
)

type createStub struct {
	out createUC.Output
	err error
}

func (s createStub) Do(
	_ context.Context, _ createUC.Input,
) (createUC.Output, error) {
	return s.out, s.err
}

type getStub struct {
	out model.Trip
	err error
}

func (s getStub) Do(
	_ context.Context, _ uuid.UUID,
) (model.Trip, error) {
	return s.out, s.err
}

type finishStub struct {
	out model.Trip
	err error
}

func (s finishStub) Do(
	_ context.Context, _ uuid.UUID, _ time.Time,
) (model.Trip, error) {
	return s.out, s.err
}

type addStub struct {
	out addUC.Output
	err error
}

func (s addStub) Do(
	_ context.Context, _ addUC.Input,
) (addUC.Output, error) {
	return s.out, s.err
}

type listStub struct {
	out   []model.Position
	err   error
	check func(uuid.UUID, model.PositionFilter)
}

func (s listStub) DoFiltered(
	_ context.Context,
	id uuid.UUID,
	filter model.PositionFilter,
) ([]model.Position, error) {
	if s.check != nil {
		s.check(id, filter)
	}

	return s.out, s.err
}

func checkCode(t *testing.T, err error, want codes.Code) {
	t.Helper()

	if got := status.Code(err); got != want {
		t.Fatalf("code = %v, want %v", got, want)
	}
}

func TestHandlersSuccess(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	mt := model.Trip{
		ID:     id,
		Status: trip.StatusActive,
	}

	p := model.Position{
		ID:     1,
		TripID: id,
	}

	t.Run("create", func(t *testing.T) {
		h := grpcCreate.New(createStub{
			out: createUC.Output{Trip: mt},
		})

		out, err := h.CreateTrip(ctx, &tripv1.CreateTripRequest{
			UserId:     uuid.NewString(),
			DriverId:   uuid.NewString(),
			StartPoint: &tripv1.Coordinates{},
			EndPoint:   &tripv1.Coordinates{},
			Price:      100,
		})

		checkCode(t, err, codes.OK)

		if out.GetId() != id.String() {
			t.Fatal("unexpected trip id")
		}
	})

	t.Run("get", func(t *testing.T) {
		h := grpcGet.New(getStub{out: mt})

		out, err := h.GetTrip(ctx, &tripv1.GetTripRequest{
			TripId: id.String(),
		})

		checkCode(t, err, codes.OK)

		if out.GetId() != id.String() {
			t.Fatal("unexpected trip id")
		}
	})

	t.Run("finish", func(t *testing.T) {
		completed := mt
		completed.Status = trip.StatusCompleted

		h := grpcFinish.New(finishStub{out: completed})

		out, err := h.FinishTrip(ctx, &tripv1.FinishTripRequest{
			TripId: id.String(),
		})

		checkCode(t, err, codes.OK)

		if out.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
			t.Fatal("unexpected trip status")
		}
	})

	t.Run("add", func(t *testing.T) {
		h := grpcAdd.New(addStub{
			out: addUC.Output{Position: p},
		})

		out, err := h.AddPosition(ctx, &tripv1.AddPositionRequest{
			TripId:      id.String(),
			Coordinates: &tripv1.Coordinates{},
			RecordedAt:  timestamppb.Now(),
		})

		checkCode(t, err, codes.OK)

		if out.GetId() != p.ID {
			t.Fatal("unexpected position id")
		}
	})

	t.Run("list", func(t *testing.T) {
		h := grpcList.New(listStub{
			out: []model.Position{p},
		})

		out, err := h.ListPositions(ctx, &tripv1.ListPositionsRequest{
			TripId: id.String(),
		})

		checkCode(t, err, codes.OK)

		if len(out.GetPositions()) != 1 ||
			out.GetPositions()[0].GetId() != p.ID {
			t.Fatal("unexpected positions")
		}
	})
}

func TestHandlersDomainErrors(t *testing.T) {
	ctx := context.Background()
	id := uuid.NewString()

	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"validation", &trip.ValidationError{Field: "price"}, codes.InvalidArgument},
		{"not_found", trip.ErrTripNotFound, codes.NotFound},
		{"completed", trip.ErrTripCompleted, codes.FailedPrecondition},
		{"busy", trip.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("database error"), codes.Internal},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := grpcCreate.New(createStub{err: tt.err}).
				CreateTrip(ctx, &tripv1.CreateTripRequest{
					UserId:     uuid.NewString(),
					DriverId:   uuid.NewString(),
					StartPoint: &tripv1.Coordinates{},
					EndPoint:   &tripv1.Coordinates{},
				})
			checkCode(t, err, tt.want)

			_, err = grpcGet.New(getStub{err: tt.err}).
				GetTrip(ctx, &tripv1.GetTripRequest{TripId: id})
			checkCode(t, err, tt.want)

			_, err = grpcFinish.New(finishStub{err: tt.err}).
				FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
			checkCode(t, err, tt.want)

			_, err = grpcAdd.New(addStub{err: tt.err}).
				AddPosition(ctx, &tripv1.AddPositionRequest{
					TripId:      id,
					Coordinates: &tripv1.Coordinates{},
					RecordedAt:  timestamppb.Now(),
				})
			checkCode(t, err, tt.want)

			_, err = grpcList.New(listStub{err: tt.err}).
				ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id})
			checkCode(t, err, tt.want)
		})
	}
}

func TestHandlersInvalidRequest(t *testing.T) {
	ctx := context.Background()

	_, err := grpcCreate.New(createStub{}).
		CreateTrip(ctx, &tripv1.CreateTripRequest{})
	checkCode(t, err, codes.InvalidArgument)

	_, err = grpcGet.New(getStub{}).
		GetTrip(ctx, &tripv1.GetTripRequest{})
	checkCode(t, err, codes.InvalidArgument)

	_, err = grpcFinish.New(finishStub{}).
		FinishTrip(ctx, &tripv1.FinishTripRequest{})
	checkCode(t, err, codes.InvalidArgument)

	_, err = grpcAdd.New(addStub{}).
		AddPosition(ctx, &tripv1.AddPositionRequest{})
	checkCode(t, err, codes.InvalidArgument)

	_, err = grpcList.New(listStub{}).
		ListPositions(ctx, &tripv1.ListPositionsRequest{})
	checkCode(t, err, codes.InvalidArgument)
}

func TestListPositionsFilters(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()

	from := time.Now().UTC().Truncate(time.Second)
	to := from.Add(time.Hour)

	called := false

	h := grpcList.New(listStub{
		check: func(gotID uuid.UUID, filter model.PositionFilter) {
			called = true

			if gotID != id {
				t.Fatal("unexpected trip id")
			}

			if filter.From == nil || !filter.From.Equal(from) {
				t.Fatal("unexpected from")
			}

			if filter.To == nil || !filter.To.Equal(to) {
				t.Fatal("unexpected to")
			}

			if filter.Limit != 10 {
				t.Fatal("unexpected limit")
			}
		},
	})

	_, err := h.ListPositions(ctx, &tripv1.ListPositionsRequest{
		TripId: id.String(),
		From:   timestamppb.New(from),
		To:     timestamppb.New(to),
		Limit:  10,
	})

	checkCode(t, err, codes.OK)

	if !called {
		t.Fatal("usecase was not called")
	}
}

func TestGetTripLastPositionAt(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()
	now := time.Now().UTC()

	h := grpcGet.New(getStub{
		out: model.Trip{
			ID:             id,
			Status:         trip.StatusActive,
			LastPositionAt: &now,
		},
	})

	out, err := h.GetTrip(ctx, &tripv1.GetTripRequest{
		TripId: id.String(),
	})

	checkCode(t, err, codes.OK)

	if out.GetLastPositionAt() == nil {
		t.Fatal("last_position_at is missing")
	}

	if !out.GetLastPositionAt().AsTime().Equal(now) {
		t.Fatal("unexpected last_position_at")
	}
}
