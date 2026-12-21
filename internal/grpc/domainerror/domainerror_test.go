package domainerror

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/toooriii/tori/internal/domain/trip"
)

func TestToGRPC(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "not found",
			err:  trip.ErrTripNotFound,
			want: codes.NotFound,
		},
		{
			name: "completed",
			err:  trip.ErrTripCompleted,
			want: codes.FailedPrecondition,
		},
		{
			name: "driver busy",
			err:  trip.ErrDriverBusy,
			want: codes.AlreadyExists,
		},
		{
			name: "idempotency conflict",
			err:  trip.ErrIdempotencyConflict,
			want: codes.AlreadyExists,
		},
		{
			name: "internal error",
			err:  errors.New("database unavailable"),
			want: codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := status.Code(ToGRPC(tt.err))

			if got != tt.want {
				t.Fatalf(
					"code = %v, want %v",
					got,
					tt.want,
				)
			}
		})
	}
}
