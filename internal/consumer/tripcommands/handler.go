package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/model"
	"github.com/toooriii/tori/internal/usecase/trip/create"
)

const (
	ResultOK        = "ok"
	ResultDuplicate = "duplicate"
	ResultDLQ       = "dlq"
)

var (
	ErrInvalidJSON    = errors.New("invalid json")
	ErrInvalidCommand = errors.New("invalid command")
)

type Handler struct {
	uc commandUseCase
}

func New(uc commandUseCase) *Handler {
	return &Handler{uc: uc}
}

func (h *Handler) Handle(
	ctx context.Context,
	body []byte,
) (string, error) {
	var cmd event.CreateTripCommand

	if err := json.Unmarshal(body, &cmd); err != nil {
		return ResultDLQ, fmt.Errorf(
			"%w: %v", ErrInvalidJSON, err,
		)
	}

	if err := validate(cmd); err != nil {
		return ResultDLQ, fmt.Errorf(
			"%w: %v", ErrInvalidCommand, err,
		)
	}

	duplicate, err := h.uc.Do(
		ctx,
		cmd.CommandID,
		create.Input{
			UserID:   cmd.UserID,
			DriverID: cmd.DriverID,
			Start: model.Point{
				Latitude:  *cmd.StartPoint.Latitude,
				Longitude: *cmd.StartPoint.Longitude,
			},
			End: model.Point{
				Latitude:  *cmd.EndPoint.Latitude,
				Longitude: *cmd.EndPoint.Longitude,
			},
			Price: *cmd.Price,
			Now:   time.Now().UTC(),
		},
	)
	if err != nil {
		return ResultDLQ, err
	}

	if duplicate {
		return ResultDuplicate, nil
	}

	return ResultOK, nil
}

func validate(cmd event.CreateTripCommand) error {
	switch {
	case cmd.CommandID == uuid.Nil:
		return errors.New("command_id is required")

	case cmd.UserID == uuid.Nil:
		return errors.New("user_id is required")

	case cmd.DriverID == uuid.Nil:
		return errors.New("driver_id is required")

	case cmd.StartPoint == nil:
		return errors.New("start_point is required")

	case cmd.StartPoint.Latitude == nil ||
		cmd.StartPoint.Longitude == nil:
		return errors.New("start_point coordinates are required")

	case cmd.EndPoint == nil:
		return errors.New("end_point is required")

	case cmd.EndPoint.Latitude == nil ||
		cmd.EndPoint.Longitude == nil:
		return errors.New("end_point coordinates are required")

	case cmd.Price == nil:
		return errors.New("price is required")

	case cmd.IssuedAt.IsZero():
		return errors.New("issued_at is required")
	}

	return nil
}
