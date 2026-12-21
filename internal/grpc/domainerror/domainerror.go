package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/toooriii/tori/internal/domain/position"
	"github.com/toooriii/tori/internal/domain/trip"
)

func ToGRPC(err error) error {
	if err == nil {
		return nil
	}

	var tripValidation *trip.ValidationError
	var positionValidation *position.ValidationError

	switch {
	case errors.As(err, &tripValidation),
		errors.As(err, &positionValidation):
		return status.Error(codes.InvalidArgument, err.Error())

	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, err.Error())

	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, err.Error())

	case errors.Is(err, trip.ErrDriverBusy),
		errors.Is(err, trip.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, err.Error())

	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
