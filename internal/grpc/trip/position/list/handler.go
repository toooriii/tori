package list

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	"github.com/toooriii/tori/internal/model"
)

type useCase interface {
	DoFiltered(
		ctx context.Context,
		id uuid.UUID,
		filter model.PositionFilter,
	) ([]model.Position, error)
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

	filter := model.PositionFilter{
		Limit: req.GetLimit(),
	}

	if req.GetFrom() != nil {
		from, err := convert.Time(req.GetFrom())
		if err != nil {
			return nil, err
		}

		filter.From = &from
	}

	if req.GetTo() != nil {
		to, err := convert.Time(req.GetTo())
		if err != nil {
			return nil, err
		}

		filter.To = &to
	}

	out, err := h.uc.DoFiltered(ctx, id, filter)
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
