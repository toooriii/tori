package finish_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/domain/trip"
	"github.com/toooriii/tori/internal/model"
	"github.com/toooriii/tori/internal/usecase/trip/finish"
)

func passthrough(
	ctx context.Context,
	fn func(context.Context) error,
) error {
	return fn(ctx)
}

type stubSubscriptions struct {
	finished []uuid.UUID
}

func (s *stubSubscriptions) Finish(id uuid.UUID) {
	s.finished = append(s.finished, id)
}

type stubOutbox struct {
	err    error
	events []event.TripCompletedEvent
	ctx    context.Context
}

func (s *stubOutbox) Save(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	s.ctx = ctx
	s.events = append(s.events, e)

	return s.err
}

func TestUseCase_Do_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	userID := uuid.New()
	driverID := uuid.New()
	now := time.Now().UTC()
	startedAt := now.Add(-time.Hour)

	outbox := &stubOutbox{}
	subscriptions := &stubSubscriptions{}

	ctx := context.Background()
	txCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	tx.EXPECT().
		Do(ctx, gomock.Any()).
		DoAndReturn(func(
			_ context.Context,
			fn func(context.Context) error,
		) error {
			return fn(txCtx)
		})

	repo.EXPECT().
		Get(txCtx, id).
		Return(model.Trip{
			ID:        id,
			UserID:    userID,
			DriverID:  driverID,
			Status:    trip.StatusActive,
			StartedAt: startedAt,
		}, nil)

	repo.EXPECT().
		Finish(txCtx, id, now).
		Return(model.Trip{
			ID:         id,
			UserID:     userID,
			DriverID:   driverID,
			Price:      1450,
			Status:     trip.StatusCompleted,
			StartedAt:  startedAt,
			FinishedAt: &now,
		}, nil)

	repo.EXPECT().
		AddHistory(
			txCtx,
			id,
			gomock.Any(),
			"completed",
			"trip finished",
		).
		Return(nil)

	uc := finish.New(repo, tx, outbox, subscriptions)

	out, err := uc.Do(ctx, id, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if out.Status != trip.StatusCompleted {
		t.Fatalf("unexpected status: %v", out.Status)
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected one outbox event, got %d", len(outbox.events))
	}

	e := outbox.events[0]

	if e.EventID == uuid.Nil ||
		e.EventType != event.TripCompletedType ||
		e.TripID != id ||
		e.UserID != userID ||
		e.DriverID != driverID ||
		e.Price != 1450 ||
		!e.StartedAt.Equal(startedAt) ||
		!e.FinishedAt.Equal(now) ||
		!e.OccurredAt.Equal(now) {
		t.Fatalf("unexpected event: %+v", e)
	}

	if outbox.ctx != txCtx {
		t.Fatal("event must be saved using transaction context")
	}

	if len(subscriptions.finished) != 1 ||
		subscriptions.finished[0] != id {
		t.Fatal("expected trip subscriptions to be closed")
	}
}

func TestUseCase_Do_AlreadyCompleted(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	outbox := &stubOutbox{}
	subscriptions := &stubSubscriptions{}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(passthrough)

	repo.EXPECT().
		Get(gomock.Any(), id).
		Return(model.Trip{
			ID:     id,
			Status: trip.StatusCompleted,
		}, nil)

	uc := finish.New(repo, tx, outbox, subscriptions)

	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(outbox.events) != 0 {
		t.Fatal("unexpected outbox event")
	}

	if len(subscriptions.finished) != 0 {
		t.Fatal("subscriptions must not be closed on error")
	}
}

func TestUseCase_Do_NotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	outbox := &stubOutbox{}
	subscriptions := &stubSubscriptions{}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(passthrough)

	repo.EXPECT().
		Get(gomock.Any(), id).
		Return(model.Trip{}, trip.ErrTripNotFound)

	uc := finish.New(repo, tx, outbox, subscriptions)

	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(outbox.events) != 0 {
		t.Fatal("unexpected outbox event")
	}

	if len(subscriptions.finished) != 0 {
		t.Fatal("subscriptions must not be closed on error")
	}
}

func TestUseCase_Do_OutboxError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	outbox := &stubOutbox{
		err: errors.New("outbox insert failed"),
	}

	subscriptions := &stubSubscriptions{}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(passthrough)

	repo.EXPECT().
		Get(gomock.Any(), id).
		Return(model.Trip{
			ID:     id,
			Status: trip.StatusActive,
		}, nil)

	repo.EXPECT().
		Finish(gomock.Any(), id, now).
		Return(model.Trip{
			ID:         id,
			Status:     trip.StatusCompleted,
			StartedAt:  now.Add(-time.Hour),
			FinishedAt: &now,
		}, nil)

	repo.EXPECT().
		AddHistory(
			gomock.Any(),
			id,
			gomock.Any(),
			"completed",
			"trip finished",
		).
		Return(nil)

	uc := finish.New(repo, tx, outbox, subscriptions)

	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, outbox.err) {
		t.Fatalf("expected outbox error, got %v", err)
	}

	if len(outbox.events) != 1 {
		t.Fatal("expected one attempted outbox save")
	}

	if len(subscriptions.finished) != 0 {
		t.Fatal("subscriptions must not be closed on error")
	}
}

func TestUseCase_Do_HistoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()
	historyErr := errors.New("history insert failed")

	outbox := &stubOutbox{}
	subscriptions := &stubSubscriptions{}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(passthrough)

	repo.EXPECT().
		Get(gomock.Any(), id).
		Return(model.Trip{
			ID:     id,
			Status: trip.StatusActive,
		}, nil)

	repo.EXPECT().
		Finish(gomock.Any(), id, now).
		Return(model.Trip{
			ID:     id,
			Status: trip.StatusCompleted,
		}, nil)

	repo.EXPECT().
		AddHistory(
			gomock.Any(),
			id,
			gomock.Any(),
			"completed",
			"trip finished",
		).
		Return(historyErr)

	uc := finish.New(repo, tx, outbox, subscriptions)

	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, historyErr) {
		t.Fatalf("expected history error, got %v", err)
	}

	if len(outbox.events) != 0 {
		t.Fatal("event must not be saved after history error")
	}

	if len(subscriptions.finished) != 0 {
		t.Fatal("subscriptions must not be closed on error")
	}
}
