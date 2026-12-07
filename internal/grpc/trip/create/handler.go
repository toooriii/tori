package create

import (
	"context"
	"time"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/convert"
	"github.com/toooriii/tori/internal/grpc/domainerror"
	uc "github.com/toooriii/tori/internal/usecase/trip/create"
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

func (h *Handler) CreateTrip(
	ctx context.Context,
	req *tripv1.CreateTripRequest,
) (*tripv1.Trip, error) {
	userID, err := convert.UUID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, err
	}

	driverID, err := convert.UUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, err
	}

	start, err := convert.Point(req.GetStartPoint())
	if err != nil {
		return nil, err
	}

	end, err := convert.Point(req.GetEndPoint())
	if err != nil {
		return nil, err
	}

	out, err := h.uc.Do(ctx, uc.Input{
		UserID:   userID,
		DriverID: driverID,
		Start:    start,
		End:      end,
		Price:    req.GetPrice(),
		Now:      time.Now().UTC(),
	})
	if err != nil {
		return nil, domainerror.ToGRPC(err)
	}

	return convert.Trip(out.Trip), nil
}
