package tripcommands

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/domain/trip"
	"github.com/toooriii/tori/internal/usecase/trip/create"
)

type stubUseCase struct {
	duplicate bool
	err       error
	calls     int
	commandID uuid.UUID
	input     create.Input
}

func (s *stubUseCase) Do(
	_ context.Context,
	id uuid.UUID,
	in create.Input,
) (bool, error) {
	s.calls++
	s.commandID = id
	s.input = in

	return s.duplicate, s.err
}

const validCommand = `{
	"command_id": "44444444-4444-4444-8444-444444444444",
	"user_id": "11111111-1111-4111-8111-111111111111",
	"driver_id": "33333333-3333-4333-8333-333333333333",
	"start_point": {
		"latitude": 59.93,
		"longitude": 30.31
	},
	"end_point": {
		"latitude": 59.95,
		"longitude": 30.35
	},
	"price": 2000,
	"issued_at": "2026-12-07T19:39:00Z"
}`

func TestHandler_Success(t *testing.T) {
	uc := &stubUseCase{}
	h := New(uc)

	result, err := h.Handle(
		context.Background(),
		[]byte(validCommand),
	)

	if err != nil || result != ResultOK {
		t.Fatalf("result=%s err=%v", result, err)
	}

	if uc.calls != 1 || uc.input.Price != 2000 {
		t.Fatal("unexpected usecase input")
	}

	if uc.commandID.String() !=
		"44444444-4444-4444-8444-444444444444" {
		t.Fatal("unexpected command id")
	}
}

func TestHandler_Duplicate(t *testing.T) {
	uc := &stubUseCase{duplicate: true}
	h := New(uc)

	result, err := h.Handle(
		context.Background(),
		[]byte(validCommand),
	)

	if err != nil || result != ResultDuplicate {
		t.Fatalf("result=%s err=%v", result, err)
	}
}

func TestHandler_InvalidJSON(t *testing.T) {
	uc := &stubUseCase{}
	h := New(uc)

	result, err := h.Handle(
		context.Background(),
		[]byte(`{"command_id":`),
	)

	if result != ResultDLQ ||
		!errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("result=%s err=%v", result, err)
	}

	if uc.calls != 0 {
		t.Fatal("invalid command reached usecase")
	}
}

func TestHandler_InvalidCommand(t *testing.T) {
	uc := &stubUseCase{}
	h := New(uc)

	result, err := h.Handle(
		context.Background(),
		[]byte(`{}`),
	)

	if result != ResultDLQ ||
		!errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("result=%s err=%v", result, err)
	}

	if uc.calls != 0 {
		t.Fatal("invalid command reached usecase")
	}
}

func TestHandler_DriverBusy(t *testing.T) {
	uc := &stubUseCase{err: trip.ErrDriverBusy}
	h := New(uc)

	result, err := h.Handle(
		context.Background(),
		[]byte(validCommand),
	)

	if result != ResultDLQ ||
		!errors.Is(err, trip.ErrDriverBusy) {
		t.Fatalf("result=%s err=%v", result, err)
	}
}

func TestHandler_AfterInvalidCommand(t *testing.T) {
	uc := &stubUseCase{}
	h := New(uc)

	_, _ = h.Handle(
		context.Background(),
		[]byte(`invalid json`),
	)

	result, err := h.Handle(
		context.Background(),
		[]byte(validCommand),
	)

	if err != nil || result != ResultOK {
		t.Fatalf("result=%s err=%v", result, err)
	}
}
