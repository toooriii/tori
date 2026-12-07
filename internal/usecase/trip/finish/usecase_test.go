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

func passthrough(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

type stubSubscriptions struct{}

func (stubSubscriptions) Finish(_ uuid.UUID) {}

type stubPublisher struct {
	err    error
	events []event.TripCompletedEvent
}

func (p *stubPublisher) PublishTripCompleted(
	_ context.Context,
	e event.TripCompletedEvent,
) error {
	p.events = append(p.events, e)
	return p.err
}

func TestUseCase_Do_Success(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(passthrough)
	repo.EXPECT().Get(gomock.Any(), id).Return(model.Trip{
		ID: id, Status: trip.StatusActive,
	}, nil)
	repo.EXPECT().Finish(gomock.Any(), id, now).Return(model.Trip{
		ID: id, Status: trip.StatusCompleted,
	}, nil)
	repo.EXPECT().AddHistory(gomock.Any(), id, gomock.Any(), "completed", "trip finished").Return(nil)

	uc := finish.New(
		repo, tx, &stubPublisher{}, stubSubscriptions{},
	)
	out, err := uc.Do(context.Background(), id, now)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if out.Status != trip.StatusCompleted {
		t.Fatalf("status = %v", out.Status)
	}
}

func TestUseCase_Do_AlreadyCompleted(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(passthrough)
	repo.EXPECT().Get(gomock.Any(), id).Return(model.Trip{
		ID: id, Status: trip.StatusCompleted,
	}, nil)

	uc := finish.New(
		repo, tx, &stubPublisher{}, stubSubscriptions{},
	)
	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("err = %v", err)
	}
}

func TestUseCase_Do_NotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	now := time.Now().UTC()

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(passthrough)
	repo.EXPECT().Get(gomock.Any(), id).Return(model.Trip{}, trip.ErrTripNotFound)

	uc := finish.New(
		repo, tx, &stubPublisher{}, stubSubscriptions{},
	)
	_, err := uc.Do(context.Background(), id, now)
	if !errors.Is(err, trip.ErrTripNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestUseCase_Do_PublishError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	id := uuid.New()
	userID := uuid.New()
	driverID := uuid.New()
	now := time.Now().UTC()

	publisher := &stubPublisher{
		err: errors.New("kafka unavailable"),
	}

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
			UserID:     userID,
			DriverID:   driverID,
			Price:      1450,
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

	uc := finish.New(
		repo, tx, publisher, stubSubscriptions{},
	)

	out, err := uc.Do(context.Background(), id, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if out.Status != trip.StatusCompleted {
		t.Fatalf("unexpected status: %v", out.Status)
	}

	if len(publisher.events) != 1 {
		t.Fatalf("expected one event, got %d", len(publisher.events))
	}

	e := publisher.events[0]

	if e.EventID == uuid.Nil ||
		e.TripID != id ||
		e.UserID != userID ||
		e.DriverID != driverID ||
		e.Price != 1450 ||
		e.EventType != event.TripCompletedType ||
		!e.FinishedAt.Equal(now) {
		t.Fatalf("unexpected event: %+v", e)
	}
}
