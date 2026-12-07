package list

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	"github.com/toooriii/tori/internal/model"
)

type useCase interface {
	Do(ctx context.Context, id uuid.UUID) ([]model.Position, error)
}

type Handler struct {
	uc useCase
}

func New(u useCase) *Handler {
	return &Handler{uc: u}
}

func (h *Handler) ListPositions(
	ctx context.Context,
	req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	if req.GetFrom() != nil || req.GetTo() != nil || req.GetLimit() != 0 {
		return nil, status.Error(
			codes.InvalidArgument, "position filters are not supported yet",
		)
	}

	out, err := h.uc.Do(ctx, id)
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	result := make([]*tripv1.Position, 0, len(out))

	for _, p := range out {
		result = append(result, convert.Position(p))
	}

	return &tripv1.ListPositionsResponse{
		Positions: result,
	}, nil
}
