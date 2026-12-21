package finish

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/domain/trip"
	"github.com/toooriii/tori/internal/model"
)

var tripsCompleted, _ = otel.Meter("trip-service/usecase").Int64Counter(
	"tripgo.trips.completed",
	metric.WithUnit("{trip}"),
	metric.WithDescription("Completed trips"),
)

type UseCase struct {
	trips         tripRepository
	tx            txManager
	outbox        outboxRepository
	subscriptions subscriptionCloser
}

func New(
	trips tripRepository,
	tx txManager,
	outbox outboxRepository,
	subscriptions subscriptionCloser,
) *UseCase {
	return &UseCase{
		trips:         trips,
		tx:            tx,
		outbox:        outbox,
		subscriptions: subscriptions,
	}
}

func (uc *UseCase) Do(
	ctx context.Context,
	id uuid.UUID,
	now time.Time,
) (model.Trip, error) {
	var out model.Trip

	err := uc.tx.Do(ctx, func(ctx context.Context) error {
		got, err := uc.trips.Get(ctx, id)
		if err != nil {
			return err
		}

		domainTrip := got.ToDomain()
		if err := domainTrip.Finish(now); err != nil {
			return err
		}

		out, err = uc.trips.Finish(ctx, id, now)
		if err != nil {
			return err
		}

		from := string(trip.StatusActive)

		if err := uc.trips.AddHistory(
			ctx,
			out.ID,
			&from,
			string(trip.StatusCompleted),
			"trip finished",
		); err != nil {
			return err
		}

		finishedAt := now.UTC()
		if out.FinishedAt != nil {
			finishedAt = out.FinishedAt.UTC()
		}

		e := event.TripCompletedEvent{
			EventID:    uuid.New(),
			EventType:  event.TripCompletedType,
			TripID:     out.ID,
			UserID:     out.UserID,
			DriverID:   out.DriverID,
			Price:      out.Price,
			StartedAt:  out.StartedAt.UTC(),
			FinishedAt: finishedAt,
			OccurredAt: now.UTC(),
		}

		return uc.outbox.Save(ctx, e)
	})
	if err != nil {
		return model.Trip{}, err
	}

	tripsCompleted.Add(ctx, 1)
	uc.subscriptions.Finish(id)

	return out, nil
}
