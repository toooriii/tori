package add

import (
	"context"
	"time"

	"github.com/toooriii/tori/internal/domain/position"
	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	uc "github.com/toooriii/tori/internal/usecase/trip/position/add"
)

type useCase interface {
	Do(ctx context.Context, in uc.Input) (uc.Output, error)
}

type Handler struct {
	uc useCase
}

func New(u useCase) *Handler {
	return &Handler{uc: u}
}

func (h *Handler) AddPosition(
	ctx context.Context,
	req *tripv1.AddPositionRequest,
) (*tripv1.Position, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}

	point, err := convert.Point(req.GetCoordinates())
	if err != nil {
		return nil, err
	}

	recordedAt, err := convert.Time(req.GetRecordedAt())
	if err != nil {
		return nil, err
	}

	out, err := h.uc.Do(ctx, uc.Input{
		TripID: id,
		Coordinates: position.Coordinates{
			Latitude:  point.Latitude,
			Longitude: point.Longitude,
		},
		RecordedAt: recordedAt,
		Now:        time.Now().UTC(),
	})
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	return convert.Position(out.Position), nil
}
