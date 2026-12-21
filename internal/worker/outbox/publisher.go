package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/toooriii/tori/internal/config"
	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/infra/retry"
	repo "github.com/toooriii/tori/internal/repository/outbox"
)

type repository interface {
	Pending(context.Context, time.Time, int) ([]repo.Event, error)
	MarkPublished(context.Context, uuid.UUID, time.Time) error
	MarkFailed(context.Context, uuid.UUID, time.Time, string) error
	CountPending(context.Context) (int64, error)
}

type txManager interface {
	Do(context.Context, func(context.Context) error) error
}

type eventPublisher interface {
	PublishTripCompleted(context.Context, event.TripCompletedEvent) error
}

type Publisher struct {
	repo     repository
	tx       txManager
	producer eventPublisher
	cfg      config.Outbox
	policy   retry.Policy
	log      *slog.Logger

	now    func() time.Time
	random func() float64

	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func New(
	repo repository,
	tx txManager,
	producer eventPublisher,
	cfg config.Outbox,
	policy retry.Policy,
	log *slog.Logger,
) (*Publisher, error) {
	meter := otel.Meter("trip-service/outbox")

	pending, err := meter.Int64Gauge(
		"tripgo.outbox.pending",
	)
	if err != nil {
		return nil, err
	}

	published, err := meter.Int64Counter(
		"tripgo.outbox.published",
	)
	if err != nil {
		return nil, err
	}

	age, err := meter.Float64Histogram(
		"tripgo.outbox.age",
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, err
	}

	return &Publisher{
		repo:      repo,
		tx:        tx,
		producer:  producer,
		cfg:       cfg,
		policy:    policy,
		log:       log,
		now:       time.Now,
		random:    rand.Float64,
		pending:   pending,
		published: published,
		age:       age,
	}, nil
}

func (p *Publisher) Run(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	p.log.Info("outbox publisher started")
	defer p.log.Info("outbox publisher stopped")

	for ctx.Err() == nil {
		if err := p.ProcessBatch(ctx); err != nil && ctx.Err() == nil {
			p.log.ErrorContext(
				ctx,
				"outbox batch failed",
				"error", err,
			)
		}

		if count, err := p.repo.CountPending(ctx); err == nil {
			p.pending.Record(ctx, count)
		} else if ctx.Err() == nil {
			p.log.WarnContext(ctx, "count pending outbox events", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type outcome struct {
	result string
	age    float64
}

func (p *Publisher) ProcessBatch(ctx context.Context) error {
	var outcomes []outcome

	err := p.tx.Do(ctx, func(ctx context.Context) error {
		events, err := p.repo.Pending(
			ctx,
			p.now().UTC(),
			p.cfg.BatchSize,
		)
		if err != nil {
			return err
		}

		for _, e := range events {
			if err := ctx.Err(); err != nil {
				return err
			}

			result, err := p.processEvent(ctx, e)
			if err != nil {
				return err
			}

			outcomes = append(outcomes, result)
		}

		return nil
	})
	if err != nil {
		return err
	}

	for _, result := range outcomes {
		p.published.Add(
			ctx,
			1,
			metric.WithAttributes(
				attribute.String("result", result.result),
			),
		)

		if result.result == "ok" {
			p.age.Record(ctx, result.age)
		}
	}

	return nil
}

func (p *Publisher) processEvent(
	ctx context.Context,
	record repo.Event,
) (outcome, error) {
	var e event.TripCompletedEvent

	err := json.Unmarshal(record.Payload, &e)
	if err == nil {
		err = p.producer.PublishTripCompleted(ctx, e)
	}

	now := p.now().UTC()

	if err != nil {
		if ctx.Err() != nil {
			return outcome{}, ctx.Err()
		}

		delay := p.policy.Delay(
			record.Attempts,
			p.random(),
		)

		nextAttempt := now.Add(delay)

		p.log.WarnContext(
			ctx,
			"outbox publish failed",
			"event_id", record.ID.String(),
			"next_attempt_at", nextAttempt,
			"error", err,
		)

		return outcome{result: "error"}, p.repo.MarkFailed(
			ctx,
			record.ID,
			nextAttempt,
			err.Error(),
		)
	}

	return outcome{
		result: "ok",
		age:    max(0, now.Sub(record.CreatedAt).Seconds()),
	}, p.repo.MarkPublished(
		ctx,
		record.ID,
		now,
	)
}
