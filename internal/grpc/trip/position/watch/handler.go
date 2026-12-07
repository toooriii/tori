package watch

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/toooriii/tori/internal/domain/trip"
	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	"github.com/toooriii/tori/internal/model"
	positions "github.com/toooriii/tori/internal/stream/positions"
)

type getUseCase interface {
	Do(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

type Handler struct {
	get getUseCase
	hub *positions.Hub
}

func New(
	get getUseCase,
	hub *positions.Hub,
) *Handler {
	return &Handler{
		get: get,
		hub: hub,
	}
}

func (h *Handler) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream tripv1.TripService_WatchTripPositionsServer,
) error {
	ctx := stream.Context()

	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return err
	}

	sub, err := h.hub.Subscribe(id)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	defer h.hub.Unsubscribe(id, sub)

	currentTrip, err := h.get.Do(ctx, id)
	if err != nil {
		return domainerror.ToGRPC(err)
	}

	if currentTrip.Status == trip.StatusCompleted {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()

		case <-sub.Done:
			return subscriptionError(sub)

		case p, ok := <-sub.Positions:
			if !ok {
				return subscriptionError(sub)
			}

			if err := sendPosition(stream, sub, p); err != nil {
				return err
			}
		}
	}
}

func subscriptionError(sub *positions.Subscription) error {
	if errors.Is(sub.Err(), positions.ErrSlowSubscriber) {
		return status.Error(
			codes.ResourceExhausted,
			"subscriber is too slow",
		)
	}

	return nil
}

func sendPosition(
	stream tripv1.TripService_WatchTripPositionsServer,
	sub *positions.Subscription,
	p model.Position,
) error {
	done := make(chan error, 1)

	go func() {
		done <- stream.Send(convert.Position(p))
	}()

	select {
	case err := <-done:
		return err

	case <-sub.Done:
		return subscriptionError(sub)

	case <-stream.Context().Done():
		return status.FromContextError(
			stream.Context().Err(),
		).Err()
	}
}
