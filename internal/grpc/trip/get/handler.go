package get

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	"github.com/toooriii/tori/internal/model"
)

type useCase interface {
	Do(ctx context.Context, id uuid.UUID) (model.Trip, error)
}

type Handler struct {
	uc useCase
}

func New(u useCase) *Handler {
	return &Handler{uc: u}
}

func (h *Handler) GetTrip(
	ctx context.Context,
	req *tripv1.GetTripRequest,
) (*tripv1.Trip, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	out, err := h.uc.Do(ctx, id)
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	return convert.Trip(out), nil
}
